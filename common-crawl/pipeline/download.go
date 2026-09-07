// download.go — fetch WARC segments by HTTP Range request.
//
// Three download strategies, applied per WARC file:
//
//  1. Whole-file: when a single WARC contributes >= WARCWholeFileThreshold segments,
//     download the full file (~1 GB) once and extract all needed byte ranges locally.
//     One HTTP request instead of hundreds; no per-segment WAF exposure after it starts.
//
//  2. Coalesced range: when two adjacent segments are within RangeCoalesceGapMB of
//     each other in the same WARC, merge them into a single Range request and discard
//     the gap bytes. Fewer round trips at trivial cost in bandwidth.
//
//  3. Single range: one Range request per segment when the gap is too large to coalesce.
//
// The queue is sorted by WARC filename before dispatch so CloudFront sees traffic for
// one file at a time rather than random reads across many files.
//
// Retry policy (within one attempt):
//   403/429 and any 4xx: stop immediately, do not retry.
//   503: retry up to 3 times with exponential backoff + jitter, minimum 1s.
//   Other network errors: retry up to 3 times with flat 5s delay.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const commonCrawlBaseURL = "https://data.commoncrawl.org"

const (
	downloadTimeout    = 60 * time.Second
	downloadMaxRetries = 3
	downloadRetryDelay = 5 * time.Second

	// wholeFileTimeout allows plenty of time for a full ~1 GB WARC download.
	wholeFileTimeout = 30 * time.Minute

	// maxHTTPErrors aborts the download stage once this many HTTP errors accumulate.
	maxHTTPErrors = 10

	downloadFailureStateFile = ".download_failures.json"
)

// segmentHTTPError carries the HTTP status code so the caller can inspect it
// without string matching.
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
	Requested  int
	Downloaded int
	Skipped    int
	Failed     int
	TotalBytes int64
	Elapsed    time.Duration
}

// rangeJob is a download unit: one or more adjacent segments from the same WARC
// file, merged into a single HTTP Range request.
type rangeJob struct {
	filename string
	start    int64 // byte offset (inclusive)
	end      int64 // byte offset (inclusive)
	segments []Segment
}

// effectiveBaseURL returns the configured base URL or the default.
func effectiveBaseURL(cfg Config) string {
	if cfg.CommonCrawlBaseURL != "" {
		return strings.TrimRight(cfg.CommonCrawlBaseURL, "/")
	}
	return commonCrawlBaseURL
}

func effectiveUserAgent(cfg Config) string {
	if cfg.UserAgent != "" {
		return cfg.UserAgent
	}
	return DefaultUserAgent
}

// planRangeJobs groups segments from the same WARC file into coalesced rangeJobs.
// Segments must already be sorted by Offset within the group.
func planRangeJobs(segs []Segment, coalesceGapBytes int64) []rangeJob {
	if len(segs) == 0 {
		return nil
	}
	var jobs []rangeJob
	cur := rangeJob{
		filename: segs[0].Filename,
		start:    segs[0].Offset,
		end:      segs[0].Offset + segs[0].Length - 1,
		segments: []Segment{segs[0]},
	}
	for _, seg := range segs[1:] {
		gap := seg.Offset - (cur.end + 1)
		if coalesceGapBytes > 0 && gap >= 0 && gap <= coalesceGapBytes {
			// Merge: extend the current range to cover this segment.
			cur.end = seg.Offset + seg.Length - 1
			cur.segments = append(cur.segments, seg)
		} else {
			jobs = append(jobs, cur)
			cur = rangeJob{
				filename: seg.Filename,
				start:    seg.Offset,
				end:      seg.Offset + seg.Length - 1,
				segments: []Segment{seg},
			}
		}
	}
	jobs = append(jobs, cur)
	return jobs
}

// DownloadSegments fetches the segments listed for crawl + host.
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

	// Disk check: abort early rather than after partially downloading.
	if ds, err := CheckDisk(); err != nil {
		logf(lg, LevelWarn, StageDownload, "disk check failed: %v (continuing)", err)
	} else if ds.Full {
		return res, fmt.Errorf("less than %dGB free on disk (%s): %w", MinFreeGB, ds.Status, ErrDiskFull)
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

	jobStart := time.Now()

	// Filter: remove already-present and cooldown-blocked segments.
	toFetch := segments
	skippedUpFront := 0
	var preSkipFailDirty bool
	for i := 0; i < len(toFetch); {
		seg := toFetch[i]
		outPath, err := segmentOutputPath(outDir, seg)
		if err != nil {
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

	// Sort by WARC filename then by offset so traffic targets one file at a time.
	sort.Slice(toFetch, func(i, j int) bool {
		if toFetch[i].Filename != toFetch[j].Filename {
			return toFetch[i].Filename < toFetch[j].Filename
		}
		return toFetch[i].Offset < toFetch[j].Offset
	})

	// Group by WARC filename; plan whole-file vs coalesced-range strategy per group.
	wholeFileThreshold := cfg.WARCWholeFileThreshold
	if wholeFileThreshold <= 0 {
		wholeFileThreshold = 300
	}
	coalesceGap := int64(cfg.RangeCoalesceGapMB) * 1024 * 1024
	if cfg.RangeCoalesceGapMB <= 0 {
		coalesceGap = 1 * 1024 * 1024 // 1 MB default
	}

	var groups []warcGroup
	for _, seg := range toFetch {
		if len(groups) == 0 || groups[len(groups)-1].filename != seg.Filename {
			groups = append(groups, warcGroup{filename: seg.Filename})
		}
		groups[len(groups)-1].segs = append(groups[len(groups)-1].segs, seg)
	}

	var wholeFileGroups []warcGroup
	var rangeJobs []rangeJob

	for _, g := range groups {
		if len(g.segs) >= wholeFileThreshold {
			wholeFileGroups = append(wholeFileGroups, g)
			logf(lg, LevelInfo, StageDownload,
				"%s: %d segments — downloading whole WARC file", filepath.Base(g.filename), len(g.segs))
		} else {
			rangeJobs = append(rangeJobs, planRangeJobs(g.segs, coalesceGap)...)
		}
	}

	if len(wholeFileGroups) > 0 {
		logf(lg, LevelInfo, StageDownload, "%d WARC file(s) will be downloaded whole", len(wholeFileGroups))
	}
	totalRangeSegs := 0
	for _, rj := range rangeJobs {
		totalRangeSegs += len(rj.segments)
	}
	if totalRangeSegs > 0 {
		logf(lg, LevelInfo, StageDownload,
			"%d segments → %d range request(s) after coalescing (concurrency %d)",
			totalRangeSegs, len(rangeJobs), concurrency)
	}

	// HTTP client for range requests (strict timeout per request).
	rangeClient := &http.Client{Timeout: downloadTimeout}
	// HTTP client for whole-file downloads (no per-response timeout; context controls it).
	wholeClient := &http.Client{Transport: http.DefaultTransport}

	// Rate limiter: shared token channel paced by a background ticker.
	// All HTTP requests (range and whole-file) must acquire a token first.
	// AWS WAF counts requests, not bytes — pacing requests is what prevents blocks.
	intervalMS := cfg.RequestIntervalMS
	if intervalMS <= 0 {
		intervalMS = 200
	}
	rateCh := make(chan struct{}, 1)
	rateCh <- struct{}{} // first request fires immediately
	go func() {
		t := time.NewTicker(time.Duration(intervalMS) * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				select {
				case rateCh <- struct{}{}:
				default:
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	httpErrCount := 0
	failStateDirty := false
	windowBytes := int64(0)
	windowStart := jobStart
	abortErr := error(nil)

	// Mark all segments in a range job as failed in the failure state cache.
	markRangeFailed := func(rj rangeJob, code int) {
		for _, seg := range rj.segments {
			k := failureKey(seg)
			prev := failState[k]
			prev.Code = code
			prev.Count++
			prev.LastAt = time.Now()
			prev.NextAfter = prev.LastAt.Add(computeCooldown(code, prev.Count))
			failState[k] = prev
		}
		failStateDirty = true
	}
	clearRangeSuccess := func(rj rangeJob) {
		for _, seg := range rj.segments {
			k := failureKey(seg)
			if _, ok := failState[k]; ok {
				delete(failState, k)
				failStateDirty = true
			}
		}
	}

	// ---- Whole-file downloads (serial, streaming) ---------------------------

	for _, g := range wholeFileGroups {
		if ctx.Err() != nil {
			break
		}
		if abortErr != nil {
			break
		}

		// Re-check disk before each big download.
		if ds, err := CheckDisk(); err == nil && ds.Full {
			abortErr = fmt.Errorf("less than %dGB free (%s): %w", MinFreeGB, ds.Status, ErrDiskFull)
			logf(lg, LevelError, StageDownload, "%v", abortErr)
			break
		}

		select {
		case <-rateCh:
		case <-ctx.Done():
			break
		}
		logf(lg, LevelInfo, StageDownload, "downloading whole WARC: %s", filepath.Base(g.filename))
		wCtx, wCancel := context.WithTimeout(ctx, wholeFileTimeout)
		dl, failed, bytes, wErr := downloadWholeWARC(wCtx, wholeClient, cfg, g, outDir, lg)
		wCancel()

		res.Downloaded += dl
		res.Failed += failed
		res.TotalBytes += bytes
		windowBytes += bytes
		report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)

		if wErr != nil {
			logf(lg, LevelWarn, StageDownload, "whole-WARC %s: %v", filepath.Base(g.filename), wErr)
			var herr *segmentHTTPError
			if errors.As(wErr, &herr) {
				httpErrCount++
				// Mark all segments as failed.
				rj := rangeJob{filename: g.filename, segments: g.segs}
				markRangeFailed(rj, herr.code)
				if httpErrCount >= maxHTTPErrors {
					_ = saveFailureState(outDir, failState)
					abortErr = fmt.Errorf("aborting after %d HTTP errors (last was %d): %w",
						httpErrCount, herr.code, ErrRateLimited)
					logf(lg, LevelError, StageDownload, "%v", abortErr)
					break
				}
			}
		} else {
			rj := rangeJob{filename: g.filename, segments: g.segs}
			clearRangeSuccess(rj)
		}
	}

	if abortErr != nil {
		if failStateDirty {
			_ = saveFailureState(outDir, failState)
		}
		res.Elapsed = time.Since(jobStart)
		return res, abortErr
	}

	// ---- Range request pool -------------------------------------------------

	if len(rangeJobs) == 0 {
		if failStateDirty {
			_ = saveFailureState(outDir, failState)
		}
		res.Elapsed = time.Since(jobStart)
		return res, nil
	}

	type rjResult struct {
		rj       rangeJob
		elapsed  time.Duration
		bytes    int64
		dlCount  int
		halted   bool
		err      error
		httpCode int
	}

	jobs := make(chan rangeJob, len(rangeJobs))
	results := make(chan rjResult, len(rangeJobs))

	stop := make(chan struct{})
	var stopOnce sync.Once
	halt := func() { stopOnce.Do(func() { close(stop) }) }

	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for rj := range jobs {
				select {
				case <-stop:
					results <- rjResult{rj: rj, halted: true}
					continue
				default:
				}
				if ctx.Err() != nil {
					results <- rjResult{rj: rj, err: ctx.Err()}
					continue
				}
				select {
				case <-rateCh:
				case <-stop:
					results <- rjResult{rj: rj, halted: true}
					continue
				case <-ctx.Done():
					results <- rjResult{rj: rj, err: ctx.Err()}
					continue
				}
				start := time.Now()
				dlCount, bytes, err := downloadRangeJob(ctx, rangeClient, cfg, rj, outDir)
				elapsed := time.Since(start)
				rr := rjResult{rj: rj, elapsed: elapsed, bytes: bytes, dlCount: dlCount}
				if err != nil {
					rr.err = err
					var herr *segmentHTTPError
					if errors.As(err, &herr) {
						rr.httpCode = herr.code
					}
				}
				results <- rr
			}
		}()
	}

	for _, rj := range rangeJobs {
		jobs <- rj
	}
	close(jobs)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	collected := 0
	for collected < len(rangeJobs) {
		select {
		case rr := <-results:
			collected++
			if rr.halted {
				continue
			}
			if rr.err != nil {
				if ctx.Err() != nil {
					halt()
					abortErr = ctx.Err()
					for collected < len(rangeJobs) {
						<-results
						collected++
					}
					break
				}
				res.Failed += len(rr.rj.segments)
				logf(lg, LevelWarn, StageDownload, "%v", rr.err)
				if rr.httpCode != 0 {
					httpErrCount++
					markRangeFailed(rr.rj, rr.httpCode)
					if httpErrCount >= maxHTTPErrors {
						halt()
						_ = saveFailureState(outDir, failState)
						abortErr = fmt.Errorf("aborting after %d HTTP errors (last was %d) — backing off %s: %w",
							httpErrCount, rr.httpCode, effectiveBaseURL(cfg), ErrRateLimited)
						logf(lg, LevelError, StageDownload, "%v", abortErr)
						for collected < len(rangeJobs) {
							<-results
							collected++
						}
						break
					}
				}
			} else {
				res.Downloaded += rr.dlCount
				res.TotalBytes += rr.bytes
				windowBytes += rr.bytes
				httpErrCount = 0 // reset on success — only consecutive errors abort
				clearRangeSuccess(rr.rj)
				report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
				if res.Downloaded%25 == 0 && res.Downloaded > 0 {
					windowElapsed := time.Since(windowStart)
					var mbps float64
					if windowElapsed.Seconds() > 0 {
						mbps = float64(windowBytes) / windowElapsed.Seconds() / 1e6
					}
					logf(lg, LevelInfo, StageDownload,
						"%s downloaded, %s present — last request %d segs in %s (%.2f MB/s avg over last 25)",
						commaInt(res.Downloaded), commaInt(res.Skipped),
						len(rr.rj.segments), FormatDuration(rr.elapsed), mbps)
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
		speedStr = fmt.Sprintf(" — %s transferred in %s (%.2f MB/s avg)",
			FormatBytes(res.TotalBytes), FormatDuration(res.Elapsed), mbps)
	}
	logf(lg, LevelInfo, StageDownload, "download finished — %d new, %d already present, %d failed%s",
		res.Downloaded, res.Skipped, res.Failed, speedStr)

	return res, nil
}

// downloadRangeJob fetches one rangeJob (a merged HTTP Range request covering
// one or more segments) and writes each covered segment to its output file.
func downloadRangeJob(ctx context.Context, client *http.Client, cfg Config, rj rangeJob, outDir string) (downloaded int, totalBytes int64, err error) {
	url := effectiveBaseURL(cfg) + "/" + strings.TrimLeft(rj.filename, "/")
	ua := effectiveUserAgent(cfg)

	var lastErr error
	for attempt := 0; attempt < downloadMaxRetries; attempt++ {
		if attempt > 0 {
			delay := retryDelay(lastErr, attempt)
			if err := sleepCtx(ctx, delay); err != nil {
				return downloaded, totalBytes, err
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return downloaded, totalBytes, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", rj.start, rj.end))
		req.Header.Set("User-Agent", ua)

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return downloaded, totalBytes, ctx.Err()
			}
			lastErr = err
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			lastErr = &segmentHTTPError{code: resp.StatusCode, url: url}
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				// 4xx is permanent — no retry.
				break
			}
			// 5xx: retry (with backoff for 503).
			continue
		}

		rangeSize := rj.end - rj.start + 1
		buf := make([]byte, rangeSize)
		_, readErr := io.ReadFull(resp.Body, buf)
		resp.Body.Close()
		if readErr != nil && readErr != io.ErrUnexpectedEOF {
			lastErr = readErr
			continue
		}

		// Extract each segment from the downloaded buffer.
		for _, seg := range rj.segments {
			outPath, err := segmentOutputPath(outDir, seg)
			if err != nil {
				continue
			}
			if isCompleteSegment(outPath, seg.Length) {
				downloaded++
				continue
			}
			segOff := seg.Offset - rj.start
			if segOff < 0 || segOff+seg.Length > int64(len(buf)) {
				continue
			}
			tmpPath := outPath + ".part"
			if werr := os.WriteFile(tmpPath, buf[segOff:segOff+seg.Length], 0o644); werr != nil {
				os.Remove(tmpPath)
				continue
			}
			if !isCompleteSegment(tmpPath, seg.Length) {
				os.Remove(tmpPath)
				continue
			}
			if rerr := os.Rename(tmpPath, outPath); rerr != nil {
				os.Remove(tmpPath)
				continue
			}
			downloaded++
			totalBytes += seg.Length
		}
		return downloaded, totalBytes, nil
	}

	return downloaded, totalBytes, fmt.Errorf("range %s [%d-%d] failed after %d attempt(s): %w",
		rj.filename, rj.start, rj.end, downloadMaxRetries, lastErr)
}

// retryDelay returns how long to wait before the next attempt.
// 503 uses exponential backoff with jitter; everything else uses a flat delay.
func retryDelay(lastErr error, attempt int) time.Duration {
	var herr *segmentHTTPError
	if errors.As(lastErr, &herr) && herr.code == http.StatusServiceUnavailable {
		// Exponential backoff: 1s, 2s, 4s... with ±25% jitter.
		base := time.Duration(1<<uint(attempt)) * time.Second
		jitter := time.Duration(rand.Int63n(int64(base) / 4))
		return base + jitter
	}
	return downloadRetryDelay
}

// downloadWholeWARC downloads an entire WARC file and extracts the needed segments.
func downloadWholeWARC(ctx context.Context, client *http.Client, cfg Config, g warcGroup, outDir string, lg Logger) (downloaded, failed int, totalBytes int64, err error) {
	url := effectiveBaseURL(cfg) + "/" + strings.TrimLeft(g.filename, "/")
	ua := effectiveUserAgent(cfg)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, len(g.segs), 0, err
	}
	req.Header.Set("User-Agent", ua)

	resp, err := client.Do(req)
	if err != nil {
		return 0, len(g.segs), 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, len(g.segs), 0, &segmentHTTPError{code: resp.StatusCode, url: url}
	}

	// Write to a temp file so we can seek back for each segment.
	tmpDir := filepath.Join(outDir, ".warc-whole")
	if mkErr := os.MkdirAll(tmpDir, 0o755); mkErr != nil {
		return 0, len(g.segs), 0, fmt.Errorf("creating temp dir: %w", mkErr)
	}
	base := filepath.Base(strings.TrimRight(g.filename, "/"))
	tmpPath := filepath.Join(tmpDir, base+".dl")
	defer os.Remove(tmpPath)

	tmpF, err := os.Create(tmpPath)
	if err != nil {
		return 0, len(g.segs), 0, fmt.Errorf("creating temp file: %w", err)
	}

	if _, cpErr := io.Copy(tmpF, resp.Body); cpErr != nil {
		tmpF.Close()
		return 0, len(g.segs), 0, fmt.Errorf("streaming WARC: %w", cpErr)
	}
	tmpF.Close()

	// Re-open for reading.
	rf, err := os.Open(tmpPath)
	if err != nil {
		return 0, len(g.segs), 0, fmt.Errorf("reopening temp file: %w", err)
	}
	defer rf.Close()

	for _, seg := range g.segs {
		outPath, pathErr := segmentOutputPath(outDir, seg)
		if pathErr != nil {
			logf(lg, LevelWarn, StageDownload, "segment path error: %v", pathErr)
			failed++
			continue
		}
		if isCompleteSegment(outPath, seg.Length) {
			downloaded++
			continue
		}

		tmpOut := outPath + ".part"
		segF, createErr := os.Create(tmpOut)
		if createErr != nil {
			logf(lg, LevelWarn, StageDownload, "create segment file: %v", createErr)
			failed++
			continue
		}

		sr := io.NewSectionReader(rf, seg.Offset, seg.Length)
		if _, cpErr := io.Copy(segF, sr); cpErr != nil {
			segF.Close()
			os.Remove(tmpOut)
			logf(lg, LevelWarn, StageDownload, "extract %s [%d+%d]: %v", base, seg.Offset, seg.Length, cpErr)
			failed++
			continue
		}
		segF.Close()

		if !isCompleteSegment(tmpOut, seg.Length) {
			os.Remove(tmpOut)
			logf(lg, LevelWarn, StageDownload, "extract %s [%d+%d]: wrong size", base, seg.Offset, seg.Length)
			failed++
			continue
		}
		if renErr := os.Rename(tmpOut, outPath); renErr != nil {
			os.Remove(tmpOut)
			logf(lg, LevelWarn, StageDownload, "rename segment: %v", renErr)
			failed++
			continue
		}
		downloaded++
		totalBytes += seg.Length
	}
	return downloaded, failed, totalBytes, nil
}

// segmentOutputPath names the local file for a segment.
func segmentOutputPath(outDir string, seg Segment) (string, error) {
	if seg.Filename == "" {
		return "", fmt.Errorf("segment is missing its filename field")
	}
	base := filepath.Base(strings.TrimRight(seg.Filename, "/"))
	return filepath.Join(outDir, fmt.Sprintf("%s_o%d_l%d.warc.gz", base, seg.Offset, seg.Length)), nil
}

// isCompleteSegment reports whether the file exists at exactly the expected size.
func isCompleteSegment(path string, expected int64) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return info.Size() == expected
}

// warcGroup holds all needed segments for one WARC file.
type warcGroup struct {
	filename string
	segs     []Segment
}

// CountAlreadyDownloaded checks how many of segs (in the order given) are
// already fully present in outDir. It stops at the first missing or incomplete
// file and returns the count of consecutive complete segments from the start.
// Used by the import worker to find its resume point without scanning the
// entire directory.
func CountAlreadyDownloaded(segs []Segment, outDir string) int {
	for i, seg := range segs {
		outPath, err := segmentOutputPath(outDir, seg)
		if err != nil || !isCompleteSegment(outPath, seg.Length) {
			return i
		}
	}
	return len(segs)
}

// LoadExistingSet reads all filenames in outDir into a set for O(1) lookup.
// Used by the import worker to detect already-downloaded files without
// per-segment stat calls. Call once at startup; pass the result to
// BatchAllPresent on each batch to skip re-downloading and re-ingesting.
func LoadExistingSet(outDir string) (map[string]struct{}, error) {
	entries, err := os.ReadDir(outDir)
	if os.IsNotExist(err) {
		return make(map[string]struct{}), nil
	}
	if err != nil {
		return nil, err
	}
	set := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			set[e.Name()] = struct{}{}
		}
	}
	return set, nil
}

// BatchAllPresent reports whether every segment in segs already has its
// output file in the existing set (loaded by LoadExistingSet). When true
// the caller can skip both download and ingest for this batch.
func BatchAllPresent(segs []Segment, outDir string, existing map[string]struct{}) bool {
	for _, seg := range segs {
		path, err := segmentOutputPath(outDir, seg)
		if err != nil {
			return false
		}
		if _, ok := existing[filepath.Base(path)]; !ok {
			return false
		}
	}
	return true
}

// DownloadBatch downloads exactly the given segments without re-reading the
// segment list from disk or scanning the output directory. The caller owns
// the segment list and passes the specific slice to fetch. Returns the output
// paths of all segments now on disk for the given slice (already-present files
// and newly downloaded ones), so the caller can pass them directly to ingest
// without a directory glob.
//
// segs must be sorted by Filename then Offset (BuildWARCList guarantees this).
func DownloadBatch(ctx context.Context, cfg Config, lg Logger, outDir string, segs []Segment, onProgress ProgressFunc) (DownloadResult, []string, error) {
	var res DownloadResult

	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return res, nil, fmt.Errorf("creating %s: %w", outDir, err)
	}

	if ds, err := CheckDisk(); err != nil {
		logf(lg, LevelWarn, StageDownload, "disk check failed: %v (continuing)", err)
	} else if ds.Full {
		return res, nil, fmt.Errorf("less than %dGB free on disk (%s): %w", MinFreeGB, ds.Status, ErrDiskFull)
	}

	failState, err := loadFailureState(outDir)
	if err != nil {
		return res, nil, fmt.Errorf("loading failure cache: %w", err)
	}

	now := time.Now()
	total := len(segs)

	// Stat only the given segments — no full-directory scan.
	var toFetch []Segment
	var onDisk []string
	var preSkipDirty bool

	for _, seg := range segs {
		outPath, pathErr := segmentOutputPath(outDir, seg)
		if pathErr != nil {
			res.Failed++
			logf(lg, LevelWarn, StageDownload, "segment path error: %v", pathErr)
			continue
		}
		if isCompleteSegment(outPath, seg.Length) {
			k := failureKey(seg)
			if _, ok := failState[k]; ok {
				delete(failState, k)
				preSkipDirty = true
			}
			res.Skipped++
			onDisk = append(onDisk, outPath)
			report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
			continue
		}
		if st, ok := failState[failureKey(seg)]; ok && now.Before(st.NextAfter) {
			continue
		}
		toFetch = append(toFetch, seg)
	}
	if preSkipDirty {
		_ = saveFailureState(outDir, failState)
	}

	if len(toFetch) == 0 {
		res.Elapsed = 0
		return res, onDisk, nil
	}

	// segs from BuildWARCList are already sorted by Filename then Offset;
	// toFetch preserves that order since we iterate segs sequentially.

	concurrency := cfg.DownloadConcurrency
	if concurrency <= 1 {
		concurrency = 1
	}

	wholeFileThreshold := cfg.WARCWholeFileThreshold
	if wholeFileThreshold <= 0 {
		wholeFileThreshold = 300
	}
	coalesceGap := int64(cfg.RangeCoalesceGapMB) * 1024 * 1024
	if cfg.RangeCoalesceGapMB <= 0 {
		coalesceGap = 1 * 1024 * 1024
	}

	var groups []warcGroup
	for _, seg := range toFetch {
		if len(groups) == 0 || groups[len(groups)-1].filename != seg.Filename {
			groups = append(groups, warcGroup{filename: seg.Filename})
		}
		groups[len(groups)-1].segs = append(groups[len(groups)-1].segs, seg)
	}

	var wholeFileGroups []warcGroup
	var rangeJobs []rangeJob
	for _, g := range groups {
		if len(g.segs) >= wholeFileThreshold {
			wholeFileGroups = append(wholeFileGroups, g)
			logf(lg, LevelInfo, StageDownload,
				"%s: %d segments — downloading whole WARC file", filepath.Base(g.filename), len(g.segs))
		} else {
			rangeJobs = append(rangeJobs, planRangeJobs(g.segs, coalesceGap)...)
		}
	}
	if len(wholeFileGroups) > 0 {
		logf(lg, LevelInfo, StageDownload, "%d WARC file(s) will be downloaded whole", len(wholeFileGroups))
	}
	totalRangeSegs := 0
	for _, rj := range rangeJobs {
		totalRangeSegs += len(rj.segments)
	}
	if totalRangeSegs > 0 {
		logf(lg, LevelInfo, StageDownload,
			"%d segments → %d range request(s) after coalescing (concurrency %d)",
			totalRangeSegs, len(rangeJobs), concurrency)
	}

	rangeClient := &http.Client{Timeout: downloadTimeout}
	wholeClient := &http.Client{Transport: http.DefaultTransport}

	intervalMS := cfg.RequestIntervalMS
	if intervalMS <= 0 {
		intervalMS = 200
	}
	rateCh := make(chan struct{}, 1)
	rateCh <- struct{}{}
	go func() {
		t := time.NewTicker(time.Duration(intervalMS) * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				select {
				case rateCh <- struct{}{}:
				default:
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	httpErrCount := 0
	failStateDirty := false
	windowBytes := int64(0)
	jobStart := time.Now()
	windowStart := jobStart
	abortErr := error(nil)

	markRangeFailed := func(rj rangeJob, code int) {
		for _, seg := range rj.segments {
			k := failureKey(seg)
			prev := failState[k]
			prev.Code = code
			prev.Count++
			prev.LastAt = time.Now()
			prev.NextAfter = prev.LastAt.Add(computeCooldown(code, prev.Count))
			failState[k] = prev
		}
		failStateDirty = true
	}
	clearRangeSuccess := func(rj rangeJob) {
		for _, seg := range rj.segments {
			k := failureKey(seg)
			if _, ok := failState[k]; ok {
				delete(failState, k)
				failStateDirty = true
			}
		}
	}

	for _, g := range wholeFileGroups {
		if ctx.Err() != nil || abortErr != nil {
			break
		}
		if ds, err := CheckDisk(); err == nil && ds.Full {
			abortErr = fmt.Errorf("less than %dGB free (%s): %w", MinFreeGB, ds.Status, ErrDiskFull)
			logf(lg, LevelError, StageDownload, "%v", abortErr)
			break
		}
		select {
		case <-rateCh:
		case <-ctx.Done():
			abortErr = ctx.Err()
			break
		}
		logf(lg, LevelInfo, StageDownload, "downloading whole WARC: %s", filepath.Base(g.filename))
		wCtx, wCancel := context.WithTimeout(ctx, wholeFileTimeout)
		dl, failed, bytes, wErr := downloadWholeWARC(wCtx, wholeClient, cfg, g, outDir, lg)
		wCancel()
		res.Downloaded += dl
		res.Failed += failed
		res.TotalBytes += bytes
		windowBytes += bytes
		report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
		if wErr != nil {
			logf(lg, LevelWarn, StageDownload, "whole-WARC %s: %v", filepath.Base(g.filename), wErr)
			var herr *segmentHTTPError
			if errors.As(wErr, &herr) {
				httpErrCount++
				rj := rangeJob{filename: g.filename, segments: g.segs}
				markRangeFailed(rj, herr.code)
				if httpErrCount >= maxHTTPErrors {
					_ = saveFailureState(outDir, failState)
					abortErr = fmt.Errorf("aborting after %d HTTP errors (last was %d): %w",
						httpErrCount, herr.code, ErrRateLimited)
					logf(lg, LevelError, StageDownload, "%v", abortErr)
					break
				}
			}
		} else {
			rj := rangeJob{filename: g.filename, segments: g.segs}
			clearRangeSuccess(rj)
		}
	}

	if abortErr != nil {
		if failStateDirty {
			_ = saveFailureState(outDir, failState)
		}
		res.Elapsed = time.Since(jobStart)
		return res, onDisk, abortErr
	}

	if len(rangeJobs) == 0 {
		if failStateDirty {
			_ = saveFailureState(outDir, failState)
		}
		res.Elapsed = time.Since(jobStart)
		// Collect paths for newly downloaded whole-file segments.
		for _, seg := range toFetch {
			outPath, pathErr := segmentOutputPath(outDir, seg)
			if pathErr == nil && isCompleteSegment(outPath, seg.Length) {
				onDisk = append(onDisk, outPath)
			}
		}
		return res, onDisk, nil
	}

	type rjResult struct {
		rj       rangeJob
		elapsed  time.Duration
		bytes    int64
		dlCount  int
		halted   bool
		err      error
		httpCode int
	}

	batchJobs := make(chan rangeJob, len(rangeJobs))
	results := make(chan rjResult, len(rangeJobs))
	stop := make(chan struct{})
	var stopOnce sync.Once
	halt := func() { stopOnce.Do(func() { close(stop) }) }

	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for rj := range batchJobs {
				select {
				case <-stop:
					results <- rjResult{rj: rj, halted: true}
					continue
				default:
				}
				if ctx.Err() != nil {
					results <- rjResult{rj: rj, err: ctx.Err()}
					continue
				}
				select {
				case <-rateCh:
				case <-stop:
					results <- rjResult{rj: rj, halted: true}
					continue
				case <-ctx.Done():
					results <- rjResult{rj: rj, err: ctx.Err()}
					continue
				}
				start := time.Now()
				dlCount, bytes, err := downloadRangeJob(ctx, rangeClient, cfg, rj, outDir)
				elapsed := time.Since(start)
				rr := rjResult{rj: rj, elapsed: elapsed, bytes: bytes, dlCount: dlCount}
				if err != nil {
					rr.err = err
					var herr *segmentHTTPError
					if errors.As(err, &herr) {
						rr.httpCode = herr.code
					}
				}
				results <- rr
			}
		}()
	}

	for _, rj := range rangeJobs {
		batchJobs <- rj
	}
	close(batchJobs)

	doneCh := make(chan struct{})
	go func() { wg.Wait(); close(doneCh) }()

	collected := 0
	for collected < len(rangeJobs) {
		select {
		case rr := <-results:
			collected++
			if rr.halted {
				continue
			}
			if rr.err != nil {
				if ctx.Err() != nil {
					halt()
					abortErr = ctx.Err()
					for collected < len(rangeJobs) {
						<-results
						collected++
					}
					break
				}
				res.Failed += len(rr.rj.segments)
				logf(lg, LevelWarn, StageDownload, "%v", rr.err)
				if rr.httpCode != 0 {
					httpErrCount++
					markRangeFailed(rr.rj, rr.httpCode)
					if httpErrCount >= maxHTTPErrors {
						halt()
						_ = saveFailureState(outDir, failState)
						abortErr = fmt.Errorf("aborting after %d HTTP errors (last was %d): %w",
							httpErrCount, rr.httpCode, ErrRateLimited)
						logf(lg, LevelError, StageDownload, "%v", abortErr)
						for collected < len(rangeJobs) {
							<-results
							collected++
						}
						break
					}
				}
			} else {
				res.Downloaded += rr.dlCount
				res.TotalBytes += rr.bytes
				windowBytes += rr.bytes
				httpErrCount = 0
				clearRangeSuccess(rr.rj)
				report(onProgress, StageDownload, res.Downloaded+res.Skipped, total)
				if res.Downloaded%25 == 0 && res.Downloaded > 0 {
					windowElapsed := time.Since(windowStart)
					var mbps float64
					if windowElapsed.Seconds() > 0 {
						mbps = float64(windowBytes) / windowElapsed.Seconds() / 1e6
					}
					logf(lg, LevelInfo, StageDownload,
						"%s downloaded, %s present — last request %d segs in %s (%.2f MB/s avg over last 25)",
						commaInt(res.Downloaded), commaInt(res.Skipped),
						len(rr.rj.segments), FormatDuration(rr.elapsed), mbps)
					windowBytes = 0
					windowStart = time.Now()
				}
			}
		}
	}
	<-doneCh

	if failStateDirty {
		if err := saveFailureState(outDir, failState); err != nil {
			logf(lg, LevelWarn, StageDownload, "failed to save failure cache: %v", err)
		}
	}

	if abortErr != nil {
		res.Elapsed = time.Since(jobStart)
		return res, onDisk, abortErr
	}

	res.Elapsed = time.Since(jobStart)

	// Collect paths of newly downloaded files (only these N segments — cheap).
	for _, seg := range toFetch {
		outPath, pathErr := segmentOutputPath(outDir, seg)
		if pathErr == nil && isCompleteSegment(outPath, seg.Length) {
			onDisk = append(onDisk, outPath)
		}
	}

	var speedStr string
	if res.Elapsed.Seconds() > 0 && res.TotalBytes > 0 {
		mbps := float64(res.TotalBytes) / res.Elapsed.Seconds() / 1e6
		speedStr = fmt.Sprintf(" — %s transferred in %s (%.2f MB/s avg)",
			FormatBytes(res.TotalBytes), FormatDuration(res.Elapsed), mbps)
	}
	logf(lg, LevelInfo, StageDownload, "batch download done — %d new, %d already present, %d failed%s",
		res.Downloaded, res.Skipped, res.Failed, speedStr)

	return res, onDisk, nil
}
