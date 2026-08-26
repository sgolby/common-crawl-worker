// download.go — fetch WARC segments by HTTP Range request.
//
// Port of cmd/warc-download-segments. Each segment is a byte range inside a
// multi-gigabyte WARC file on data.commoncrawl.org; a Range request pulls just
// the one record, which is why this is viable at all.
//
// The retry policy is conservative on purpose — we do not want to hammer Common
// Crawl. It matches the CLI tool exactly: 3 attempts, 5s apart, 60s timeout.
package pipeline

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const commonCrawlBaseURL = "https://data.commoncrawl.org"

const (
	downloadTimeout    = 60 * time.Second
	downloadMaxRetries = 3
	downloadRetryDelay = 5 * time.Second
)

// DownloadResult summarises a download stage run.
type DownloadResult struct {
	Requested  int // segments considered after maxNew was applied
	Downloaded int // newly fetched this run
	Skipped    int // already present at the right size
	Failed     int
	TotalBytes int64         // bytes actually transferred this run (newly downloaded only)
	Elapsed    time.Duration // wall time for the whole download stage
}

// DownloadSegments fetches the segments listed for crawl + host into
// <WARCBaseDir>/<host>/<crawl>/.
//
// maxNew caps how many *new* segments are fetched (0 means no cap); segments
// already on disk at the correct size are skipped and do not count against it.
// That makes a re-run after a cancel resume rather than restart.
func DownloadSegments(ctx context.Context, cfg Config, lg Logger, crawl, target string, maxNew int, onProgress ProgressFunc) (DownloadResult, error) {
	var res DownloadResult

	host := NormalizeToDomain(target)
	if host == "" {
		return res, fmt.Errorf("could not extract a hostname from %q", target)
	}

	listPath := cfg.WarcListPath(crawl, host)
	segments, err := LoadSegments(listPath)
	if err != nil {
		return res, fmt.Errorf("reading %s: %w", listPath, err)
	}
	if len(segments) == 0 {
		return res, fmt.Errorf("no segments listed in %s", listPath)
	}

	outDir := cfg.WARCDir(crawl, host)
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return res, fmt.Errorf("creating %s: %w", outDir, err)
	}

	total := len(segments)
	if maxNew > 0 && maxNew < total {
		logf(lg, LevelInfo, StageDownload,
			"%s segments listed; capped at %d new this run", commaInt(total), maxNew)
	} else {
		logf(lg, LevelInfo, StageDownload, "%s segment(s) to fetch into %s", commaInt(total), outDir)
	}

	client := &http.Client{Timeout: downloadTimeout}

	jobStart := time.Now()
	var windowBytes int64
	windowStart := jobStart

	for i, seg := range segments {
		if err := checkCancelled(ctx); err != nil {
			return res, err
		}
		if maxNew > 0 && res.Downloaded >= maxNew {
			logf(lg, LevelInfo, StageDownload, "reached the %d segment cap for this run", maxNew)
			break
		}
		res.Requested++

		outPath, err := segmentOutputPath(outDir, seg)
		if err != nil {
			res.Failed++
			logf(lg, LevelWarn, StageDownload, "segment %d: %v", i+1, err)
			continue
		}

		if isCompleteSegment(outPath, seg.Length) {
			res.Skipped++
			report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
			continue
		}

		segStart := time.Now()
		if err := downloadSegment(ctx, client, cfg, seg, outPath); err != nil {
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			res.Failed++
			logf(lg, LevelWarn, StageDownload, "%v", err)
			continue
		}

		segElapsed := time.Since(segStart)
		res.Downloaded++
		res.TotalBytes += seg.Length
		windowBytes += seg.Length
		report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)

		if res.Downloaded%25 == 0 {
			windowElapsed := time.Since(windowStart)
			var mbps float64
			if windowElapsed.Seconds() > 0 {
				mbps = float64(windowBytes) / windowElapsed.Seconds() / 1e6
			}
			logf(lg, LevelInfo, StageDownload, "%s downloaded, %s present — last segment %.1f MB in %s (%.2f MB/s avg over last 25)",
				commaInt(res.Downloaded), commaInt(res.Skipped),
				float64(seg.Length)/1e6, FormatDuration(segElapsed), mbps)
			windowBytes = 0
			windowStart = time.Now()
		}
	}

	res.Elapsed = time.Since(jobStart)
	var speedStr string
	if res.Elapsed.Seconds() > 0 && res.TotalBytes > 0 {
		mbps := float64(res.TotalBytes) / res.Elapsed.Seconds() / 1e6
		speedStr = fmt.Sprintf(" — %.2f GB transferred in %s (%.2f MB/s avg)",
			float64(res.TotalBytes)/1e9, FormatDuration(res.Elapsed), mbps)
	}
	logf(lg, LevelInfo, StageDownload, "download finished — %d new, %d already present, %d failed%s",
		res.Downloaded, res.Skipped, res.Failed, speedStr)

	return res, nil
}

// segmentOutputPath names the local file for a segment. The offset and length
// are in the filename so two ranges from the same WARC never collide, and so a
// file can be size-checked against the list without opening it.
func segmentOutputPath(outDir string, seg Segment) (string, error) {
	if seg.Filename == "" {
		return "", fmt.Errorf("segment is missing its filename field")
	}
	base := filepath.Base(strings.TrimRight(seg.Filename, "/"))
	return filepath.Join(outDir, fmt.Sprintf("%s_o%d_l%d.warc.gz", base, seg.Offset, seg.Length)), nil
}

// isCompleteSegment reports whether the file exists at exactly the expected
// size. Size is the whole integrity check: a Range response is either the full
// requested span or it is wrong.
func isCompleteSegment(path string, expected int64) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return info.Size() == expected
}

func downloadSegment(ctx context.Context, client *http.Client, cfg Config, seg Segment, outPath string) error {
	// Present but the wrong size means a previous run was interrupted — start
	// that one over rather than trusting it.
	if _, err := os.Stat(outPath); err == nil {
		os.Remove(outPath)
	}

	url := commonCrawlBaseURL + "/" + strings.TrimLeft(seg.Filename, "/")
	byteEnd := seg.Offset + seg.Length - 1
	ua := cfg.UserAgent
	if ua == "" {
		ua = DefaultUserAgent
	}

	var lastErr error
	for attempt := 0; attempt < downloadMaxRetries; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, downloadRetryDelay); err != nil {
				return err
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", seg.Offset, byteEnd))
		req.Header.Set("User-Agent", ua)

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastErr = err
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			// A 4xx here is a bad range or a missing WARC — retrying cannot fix it.
			lastErr = fmt.Errorf("unexpected HTTP status %d for %s", resp.StatusCode, url)
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				break
			}
			continue
		}

		tmpPath := outPath + ".part"
		writeErr := func() error {
			f, err := os.Create(tmpPath)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = io.CopyN(f, resp.Body, seg.Length)
			return err
		}()
		resp.Body.Close()

		if writeErr != nil && writeErr != io.EOF {
			lastErr = writeErr
			os.Remove(tmpPath)
			continue
		}

		if !isCompleteSegment(tmpPath, seg.Length) {
			size := int64(0)
			if st, err := os.Stat(tmpPath); err == nil {
				size = st.Size()
			}
			lastErr = fmt.Errorf("incomplete write: expected %d bytes, got %d", seg.Length, size)
			os.Remove(tmpPath)
			continue
		}

		if err := os.Rename(tmpPath, outPath); err != nil {
			return err
		}
		return nil
	}

	return fmt.Errorf("segment %s [%d-%d] failed after %d attempt(s): %v",
		seg.Filename, seg.Offset, byteEnd, downloadMaxRetries, lastErr)
}
