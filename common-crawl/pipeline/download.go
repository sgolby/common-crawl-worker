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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const commonCrawlBaseURL = "https://data.commoncrawl.org"

const (
	downloadTimeout    = 60 * time.Second
	downloadMaxRetries = 3
	downloadRetryDelay = 5 * time.Second

	// Abort the download stage once this many segments have come back with any
	// HTTP error (4xx or 5xx). This is a total for the run, not a consecutive
	// streak: an occasional success in the middle of a 403 storm must not reset
	// it, or the breaker never trips and we keep hammering their server.
	maxHTTPErrors = 10

	// Persistent cooldown cache to avoid re-requesting the same failing segment
	// across restarts/reruns.
	downloadFailureStateFile = ".download_failures.json"
)

// segmentHTTPError carries the HTTP status code from a failed fetch so the
// caller can check the code without string matching.
type segmentHTTPError struct {
	code int
	url  string
}

func (e *segmentHTTPError) Error() string {
	return fmt.Sprintf("unexpected HTTP status %d for %s", e.code, e.url)
}

type segmentFailureState struct {
	Code      int       `json:"code"`
	Count     int       `json:"count"`
	NextAfter time.Time `json:"next_after"`
	LastAt    time.Time `json:"last_at"`
}

func failureKey(seg Segment) string {
	// Key by the actual byte-range segment identity, not URL, so the cache
	// remains stable even if base URL formatting changes.
	return fmt.Sprintf("%s|%d|%d", strings.TrimLeft(seg.Filename, "/"), seg.Offset, seg.Length)
}

func loadFailureState(dir string) (map[string]segmentFailureState, error) {
	path := filepath.Join(dir, downloadFailureStateFile)
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]segmentFailureState{}, nil
		}
		return nil, err
	}
	var m map[string]segmentFailureState
	if err := json.Unmarshal(b, &m); err != nil {
		// If corrupted, start fresh rather than wedging downloads forever.
		return map[string]segmentFailureState{}, nil
	}
	if m == nil {
		m = map[string]segmentFailureState{}
	}
	return m, nil
}

func saveFailureState(dir string, m map[string]segmentFailureState) error {
	path := filepath.Join(dir, downloadFailureStateFile)
	tmp := path + ".tmp"

	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func computeCooldown(code int, count int) time.Duration {
	// Exponential backoff with caps. The goal is to stop rapid re-hits (especially
	// 403/429), without permanently black-holing a segment.
	if count < 1 {
		count = 1
	}
	var base, capd time.Duration
	switch {
	case code == http.StatusTooManyRequests || code == http.StatusForbidden:
		base = 30 * time.Minute
		capd = 24 * time.Hour
	case code >= 400 && code < 500:
		base = 1 * time.Hour
		capd = 24 * time.Hour
	case code >= 500 && code < 600:
		base = 1 * time.Minute
		capd = 30 * time.Minute
	default:
		base = 5 * time.Minute
		capd = 30 * time.Minute
	}

	d := base
	for i := 1; i < count; i++ {
		d *= 2
		if d >= capd {
			return capd
		}
	}
	if d > capd {
		return capd
	}
	return d
}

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
// maxNew caps the segment TOTAL for this domain/crawl, present + new (0 means
// no cap): segments already on disk at the correct size count toward it, so a
// requeue after a partial run tops the domain up to maxNew rather than fetching
// another maxNew on top of what is already there. A re-run still resumes
// rather than restarting, it just stops once the total is reached.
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

	failState, err := loadFailureState(outDir)
	if err != nil {
		return res, fmt.Errorf("loading failure cache: %w", err)
	}

	now := time.Now()
	cooldownSkipped := 0

	total := len(segments)
	if maxNew > 0 && maxNew < total {
		logf(lg, LevelInfo, StageDownload,
			"%s segments listed; capped at %d total for this domain", commaInt(total), maxNew)
	} else {
		logf(lg, LevelInfo, StageDownload, "%s segment(s) to fetch into %s", commaInt(total), outDir)
	}

	concurrency := cfg.DownloadConcurrency
	if concurrency <= 1 {
		concurrency = 1
	}

	client := &http.Client{Timeout: downloadTimeout}

	jobStart := time.Now()

	// Cap segments to maxNew before dispatching so workers don't race past the limit.
	toFetch := segments
	skippedUpFront := 0
	var preSkipFailDirty bool
	for i := 0; i < len(toFetch); {
		seg := toFetch[i]
		outPath, err := segmentOutputPath(outDir, seg)
		if err != nil {
			// Can't derive path — treat as failed immediately.
			toFetch = append(toFetch[:i], toFetch[i+1:]...)
			res.Failed++
			logf(lg, LevelWarn, StageDownload, "segment %d path error: %v", i+1, err)
			continue
		}
		if isCompleteSegment(outPath, seg.Length) {
			k := failureKey(seg)
			if _, ok := failState[k]; ok {
				delete(failState, k)
				preSkipFailDirty = true
			}
			skippedUpFront++
			res.Skipped++
			toFetch = append(toFetch[:i], toFetch[i+1:]...)
			report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
			continue
		}
		// Still inside its cooldown from an earlier run — do not ask for it again.
		// Without this check the persisted failure cache is write-only and every
		// restart re-hits exactly the same failing ranges.
		if st, ok := failState[failureKey(seg)]; ok && now.Before(st.NextAfter) {
			cooldownSkipped++
			toFetch = append(toFetch[:i], toFetch[i+1:]...)
			continue
		}
		i++
	}
	if preSkipFailDirty {
		_ = saveFailureState(outDir, failState)
	}
	if cooldownSkipped > 0 {
		logf(lg, LevelInfo, StageDownload,
			"%d segment(s) skipped - still in cooldown after an earlier HTTP failure", cooldownSkipped)
	}

	if maxNew > 0 {
		remaining := maxNew - skippedUpFront
		if remaining < 0 {
			remaining = 0
		}
		if len(toFetch) > remaining {
			logf(lg, LevelInfo, StageDownload,
				"%d segment(s) already present; fetching %d more to reach the %d segment target",
				skippedUpFront, remaining, maxNew)
			toFetch = toFetch[:remaining]
		}
	}
	res.Requested = len(toFetch) + skippedUpFront

	if len(toFetch) == 0 {
		logf(lg, LevelInfo, StageDownload, "all %d segment(s) already present", skippedUpFront)
		res.Elapsed = time.Since(jobStart)
		return res, nil
	}

	if concurrency > 1 {
		logf(lg, LevelInfo, StageDownload, "downloading %d segment(s) with concurrency %d", len(toFetch), concurrency)
	}

	// Parallel worker pool.
	type segResult struct {
		seg      Segment
		elapsed  time.Duration
		bytes    int64
		skipped  bool
		halted   bool // never attempted: the breaker had already tripped
		err      error
		httpCode int // non-zero on HTTP error
	}

	jobs := make(chan Segment, len(toFetch))
	results := make(chan segResult, len(toFetch))

	// Closed by the collector when the breaker trips. Workers check it before
	// every request, so tripping the breaker actually stops the traffic instead
	// of merely stopping the counting - the queue is filled up front, so without
	// this the pool still works through every remaining segment.
	stop := make(chan struct{})
	var stopOnce sync.Once
	halt := func() { stopOnce.Do(func() { close(stop) }) }

	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seg := range jobs {
				select {
				case <-stop:
					results <- segResult{seg: seg, halted: true}
					continue
				default:
				}
				if ctx.Err() != nil {
					results <- segResult{seg: seg, err: ctx.Err()}
					continue
				}
				outPath, _ := segmentOutputPath(outDir, seg)
				start := time.Now()
				_, err := downloadSegment(ctx, client, cfg, seg, outPath)
				elapsed := time.Since(start)
				sr := segResult{seg: seg, elapsed: elapsed, bytes: seg.Length}
				if err != nil {
					sr.err = err
					var herr *segmentHTTPError
					if errors.As(err, &herr) {
						sr.httpCode = herr.code
					}
				}
				results <- sr
			}
		}()
	}

	for _, seg := range toFetch {
		jobs <- seg
	}
	close(jobs)

	// Collect results in the main goroutine (all failState/logging stays single-threaded).
	windowBytes := int64(0)
	windowStart := jobStart
	httpErrCount := 0
	failStateDirty := false
	abortErr := error(nil)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	collected := 0
	for collected < len(toFetch) {
		select {
		case sr := <-results:
			collected++
			k := failureKey(sr.seg)

			if sr.halted {
				continue
			}

			if sr.err != nil {
				if ctx.Err() != nil {
					halt()
					abortErr = ctx.Err()
					// drain remaining results
					for collected < len(toFetch) {
						<-results
						collected++
					}
					break
				}
				res.Failed++
				logf(lg, LevelWarn, StageDownload, "%v", sr.err)
				if sr.httpCode != 0 {
					httpErrCount++
					prev := failState[k]
					prev.Code = sr.httpCode
					prev.Count++
					prev.LastAt = time.Now()
					prev.NextAfter = prev.LastAt.Add(computeCooldown(sr.httpCode, prev.Count))
					failState[k] = prev
					failStateDirty = true
					if httpErrCount >= maxHTTPErrors {
						halt()
						_ = saveFailureState(outDir, failState)
						abortErr = fmt.Errorf("aborting after %d HTTP errors (last was %d) - backing off %s: %w",
							httpErrCount, sr.httpCode, commonCrawlBaseURL, ErrRateLimited)
						logf(lg, LevelError, StageDownload, "%v", abortErr)
						for collected < len(toFetch) {
							<-results
							collected++
						}
						break
					}
				}
			} else {
				res.Downloaded++
				res.TotalBytes += sr.bytes
				windowBytes += sr.bytes
				if _, ok := failState[k]; ok {
					delete(failState, k)
					failStateDirty = true
				}
				report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
				if res.Downloaded%25 == 0 {
					windowElapsed := time.Since(windowStart)
					var mbps float64
					if windowElapsed.Seconds() > 0 {
						mbps = float64(windowBytes) / windowElapsed.Seconds() / 1e6
					}
					logf(lg, LevelInfo, StageDownload, "%s downloaded, %s present — last segment %.1f MB in %s (%.2f MB/s avg over last 25)",
						commaInt(res.Downloaded), commaInt(res.Skipped),
						float64(sr.seg.Length)/1e6, FormatDuration(sr.elapsed), mbps)
					windowBytes = 0
					windowStart = time.Now()
				}
			}
		}
	}
	<-done

	if failStateDirty {
		if err := saveFailureState(outDir, failState); err != nil {
			logf(lg, LevelWarn, StageDownload, "failed to save failure cache: %v", err)
		}
	}

	if abortErr != nil {
		res.Elapsed = time.Since(jobStart)
		return res, abortErr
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

func downloadSegment(ctx context.Context, client *http.Client, cfg Config, seg Segment, outPath string) (int, error) {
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
	attemptsMade := 0
	for attempt := 0; attempt < downloadMaxRetries; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, downloadRetryDelay); err != nil {
				return attemptsMade, err
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return attemptsMade, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", seg.Offset, byteEnd))
		req.Header.Set("User-Agent", ua)

		attemptsMade++

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return attemptsMade, ctx.Err()
			}
			lastErr = err
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			lastErr = &segmentHTTPError{code: resp.StatusCode, url: url}
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				// 4xx is permanent — retrying cannot fix it.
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
			return attemptsMade, err
		}
		return attemptsMade, nil
	}

	// %w, not %v: the collector uses errors.As to pull the HTTP status back out
	// of this error. Flattening it to a string blinds the circuit breaker.
	return attemptsMade, fmt.Errorf("segment %s [%d-%d] failed after %d attempt(s): %w",
		seg.Filename, seg.Offset, byteEnd, attemptsMade, lastErr)
}
