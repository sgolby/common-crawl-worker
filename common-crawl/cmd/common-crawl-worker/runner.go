// runner.go — executing one claimed job.
//
// Each job type is a sequence of pipeline stages. Progress and log lines are
// written back to common_crawl_job and common_crawl_job_log as they happen,
// because that is what the Admin panel tails — a job that reports nothing for
// four minutes is indistinguishable from a hung one.
package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

// progressWriteInterval throttles counter writes. A download reporting every
// segment would be one write per file; this keeps it to one every few seconds
// while still looking live in the UI.
const progressWriteInterval = 3 * time.Second

// runJob executes a claimed job to completion, failure, or cancellation.
// The returned error is nil for a clean finish or a cancellation; for a
// failure it is the underlying stage error, so the caller can tell a
// Common-Crawl rate-limit (pipeline.ErrRateLimited) apart from any other
// failure and back off before claiming the next job.
func (c *worker) runJob(ctx context.Context, job *jobstore.Job) error {
	jobCtx, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	c.state = jobstore.WorkerBusy
	c.currentJob = job.ID
	c.currentStage = ""
	c.cancelCurrent = cancel
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.cancelCurrent = nil
		c.mu.Unlock()
	}()

	if err := c.store.Heartbeat(jobCtx, c.workerID, jobstore.WorkerBusy, job.ID); err == nil {
		c.noteDBWrite()
	}

	c.logger.Printf("job %d: %s %s", job.ID, job.JobType, job.Domain)
	lg := c.jobLogger(jobCtx, job.ID)

	// Disk check before every job. Import jobs write large amounts of data;
	// probe/retopic jobs do not, but a consistent pre-run check avoids surprises.
	c.mu.Lock()
	diskFull := c.diskFull
	diskStatus := c.diskStatus
	c.mu.Unlock()
	if diskFull {
		msg := fmt.Sprintf("disk full (%s) — job not run", diskStatus)
		lg.Log(pipeline.LevelError, pipeline.StageDiskFull, msg)
		if ferr := c.store.FailWithStage(context.Background(), job.ID, pipeline.StageDiskFull, "Disk Full - Job not run"); ferr != nil {
			c.logger.Printf("job %d: could not mark disk-full: %v", job.ID, ferr)
		}
		return pipeline.ErrDiskFull
	}

	lg.Log(pipeline.LevelInfo, "", fmt.Sprintf("starting %s for %s on %s", job.JobType, job.Domain, c.workerID))

	var (
		summary string
		err     error
	)
	switch job.JobType {
	case jobstore.TypeProbe:
		summary, err = c.runProbeJob(jobCtx, job, lg)
	case jobstore.TypeImport:
		summary, err = c.runImportJob(jobCtx, job, lg)
	case jobstore.TypeImportURL:
		summary, err = c.runImportURLJob(jobCtx, job, lg)
	case jobstore.TypeRetopic:
		summary, err = c.runRetopicJob(jobCtx, job, lg)
	case jobstore.TypeCDXVerify:
		summary, err = c.runCDXVerifyJob(jobCtx, job, lg)
	default:
		err = fmt.Errorf("unknown job type %q", job.JobType)
	}

	// A cancelled job is not a failed one, and must not be reported as such.
	if errors.Is(err, context.Canceled) || jobCtx.Err() != nil {
		lg.Log(pipeline.LevelWarn, "", "job cancelled")
		if err := c.store.MarkCancelled(context.Background(), job.ID); err != nil {
			c.logger.Printf("job %d: could not mark cancelled: %v", job.ID, err)
		}
		c.logger.Printf("job %d: cancelled", job.ID)
		return nil
	}

	if err != nil {
		lg.Log(pipeline.LevelError, "", err.Error())
		if ferr := c.store.Fail(context.Background(), job.ID, firstLine(err.Error())); ferr != nil {
			c.logger.Printf("job %d: could not mark failed: %v", job.ID, ferr)
		}
		c.logger.Printf("job %d: failed: %v", job.ID, err)
		return err
	}

	finishedMsg := "finished on " + c.workerID
	if summary != "" {
		finishedMsg += ". " + summary
	}
	lg.Log(pipeline.LevelInfo, "", finishedMsg)
	if err := c.store.Finish(context.Background(), job.ID); err != nil {
		c.logger.Printf("job %d: could not mark done: %v", job.ID, err)
	}
	c.logger.Printf("job %d: done", job.ID)
	return nil
}

// ---------------------------------------------------------------------------
// Job types
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Probe claim loop — runs independently of the main import loop
// ---------------------------------------------------------------------------

// runProbeClaimLoop is a lightweight twin of runClaimLoop that only ever
// claims probe jobs. Because a probe is read-only and typically completes in
// seconds, it should never be stuck behind a multi-hour WARC download.
func (c *worker) runProbeClaimLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	c.drainProbeQueue(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.probeWake:
			c.drainProbeQueue(ctx)
		case <-ticker.C:
			c.drainProbeQueue(ctx)
		}
	}
}

// probeTypes is the set of lightweight, read-only job types that should never
// be blocked behind a long-running import. cdx_verify has its own loop
// (cdxverifyrunner.go) so it cannot hold up probes.
var probeTypes = []string{jobstore.TypeProbe}

func (c *worker) drainProbeQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if !c.isEnabled() || !c.canRunProbe() {
			return
		}

		job, err := c.store.ClaimNext(ctx, c.workerID, probeTypes, false)
		if err != nil {
			c.logger.Printf("probe claim failed: %v", err)
			return
		}
		if job == nil {
			return
		}

		c.runProbeJobTracked(ctx, job)
	}
}

// runProbeJobTracked wraps runProbeJob with its own cancel/tracking so the
// probe loop's cancellation is independent from the main import loop's.
func (c *worker) runProbeJobTracked(ctx context.Context, job *jobstore.Job) {
	jobCtx, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	c.probeCurrentJob = job.ID
	c.probeCancelCurrent = cancel
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.probeCurrentJob = 0
		c.probeCancelCurrent = nil
		c.mu.Unlock()
	}()

	c.logger.Printf("probe loop job %d: %s %s", job.ID, job.JobType, job.Domain)
	lg := c.jobLogger(jobCtx, job.ID)
	lg.Log(pipeline.LevelInfo, "", fmt.Sprintf("starting %s for %s on %s", job.JobType, job.Domain, c.workerID))

	var summary string
	var err error
	switch job.JobType {
	case jobstore.TypeCDXVerify:
		summary, err = c.runCDXVerifyJob(jobCtx, job, lg)
	default:
		summary, err = c.runProbeJob(jobCtx, job, lg)
	}

	if errors.Is(err, context.Canceled) || jobCtx.Err() != nil {
		lg.Log(pipeline.LevelWarn, "", "probe job cancelled")
		if merr := c.store.MarkCancelled(context.Background(), job.ID); merr != nil {
			c.logger.Printf("probe job %d: could not mark cancelled: %v", job.ID, merr)
		}
		return
	}

	if err != nil {
		lg.Log(pipeline.LevelError, "", err.Error())
		if ferr := c.store.Fail(context.Background(), job.ID, firstLine(err.Error())); ferr != nil {
			c.logger.Printf("probe job %d: could not mark failed: %v", job.ID, ferr)
		}
		c.logger.Printf("probe job %d: failed: %v", job.ID, err)
		return
	}

	finishedMsg := "finished on " + c.workerID
	if summary != "" {
		finishedMsg += ". " + summary
	}
	lg.Log(pipeline.LevelInfo, "", finishedMsg)
	if ferr := c.store.Finish(context.Background(), job.ID); ferr != nil {
		c.logger.Printf("probe job %d: could not mark done: %v", job.ID, ferr)
	}
	c.logger.Printf("probe job %d: done", job.ID)
}

// ---------------------------------------------------------------------------
// Job types
// ---------------------------------------------------------------------------

// runProbeJob answers "is this domain in Common Crawl, and roughly how big".
// The result is written to the probe cache, so the Admin interface can answer
// the same question instantly next time without involving a worker at all.
func (c *worker) runProbeJob(ctx context.Context, job *jobstore.Job, lg pipeline.Logger) (string, error) {
	crawl, err := c.resolveCrawl(ctx, job, lg)
	if err != nil {
		return "", err
	}
	res, err := c.probeAndCache(ctx, job, lg, crawl, job.Domain)
	if err != nil && strings.Contains(err.Error(), "is not present in") {
		// Absent from the crawl is a valid probe answer, not a job failure.
		lg.Log(pipeline.LevelInfo, pipeline.StageNotPresent, err.Error())
		c.setStage(ctx, job.ID, pipeline.StageNotPresent)
		return fmt.Sprintf("%s not in %s", job.Domain, crawl), nil
	}
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s in %s: %d block(s)", job.Domain, crawl, res.Blocks), nil
}

// probeAndCache runs a Common Crawl probe for host, writes it to
// common_crawl_probe_cache, and records the estimate counters on job. Used by
// every job type that touches Common Crawl, so a domain is never collected
// without also landing in the probe cache. Returns an error (aborting the
// caller) if the probe finds the domain is not present in the crawl.
func (c *worker) probeAndCache(ctx context.Context, job *jobstore.Job, lg pipeline.Logger, crawl, host string) (pipeline.ProbeResult, error) {
	c.setStage(ctx, job.ID, pipeline.StageProbe)

	res, err := pipeline.Probe(ctx, c.cfg, lg, crawl, host)
	if err != nil {
		return res, err
	}

	pages := res.Pages
	est := res.EstRecords
	if err := c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{
		EstPages:   &pages,
		EstRecords: &est,
	}); err != nil {
		c.logger.Printf("job %d: counter write failed: %v", job.ID, err)
	}
	c.noteDBWrite()

	if err := c.store.WriteProbeCache(ctx, jobstore.ProbeCacheRow{
		CrawlID:         res.CrawlID,
		Host:            res.Host,
		InCrawl:         res.InCrawl,
		Pages:           res.Pages,
		PageSize:        res.PageSize,
		Blocks:          res.Blocks,
		EstRecords:      res.EstRecords,
		SampleURL:       res.SampleURL,
		SampleStatus:    res.SampleStatus,
		SampleTimestamp: res.SampleTimestamp,
		ProbeTime:       time.Now(),
	}); err != nil {
		// The answer is already in the job row; a cache write failure costs
		// speed next time, not correctness now.
		lg.Log(pipeline.LevelWarn, pipeline.StageProbe, "could not cache the probe result: "+err.Error())
	}

	if !res.InCrawl {
		return res, fmt.Errorf("%s is not present in %s", res.Host, res.CrawlID)
	}
	return res, nil
}

// runImportJob is the full pipeline: probe, list, build the segment list,
// download, then index.
func (c *worker) runImportJob(ctx context.Context, job *jobstore.Job, lg pipeline.Logger) (string, error) {
	jobStart := time.Now()

	crawl, err := c.resolveCrawl(ctx, job, lg)
	if err != nil {
		return "", err
	}

	probeStart := time.Now()
	if _, err := c.probeAndCache(ctx, job, lg, crawl, job.Domain); err != nil {
		return "", err
	}
	probeElapsed := time.Since(probeStart)

	// ---- CDX listing -----------------------------------------------------
	c.setStage(ctx, job.ID, pipeline.StageCDXList)
	if err := c.checkCancel(ctx, job.ID); err != nil {
		return "", err
	}

	cdxStart := time.Now()
	records, err := pipeline.ListCDX(ctx, c.cfg, lg, crawl, job.Domain, c.progressWriter(ctx, job.ID))
	if err != nil {
		return "", fmt.Errorf("listing the index for %s: %w", job.Domain, err)
	}
	cdxElapsed := time.Since(cdxStart)
	n := int64(records)
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{CDXRecords: &n})
	c.noteDBWrite()

	if records == 0 {
		lg.Log(pipeline.LevelWarn, pipeline.StageCDXList, "no HTML pages found in CDX listing for "+job.Domain+" — domain may not be in this crawl")
		if err := c.store.MarkProbeCacheNotInCrawl(ctx, crawl, job.Domain); err != nil {
			lg.Log(pipeline.LevelWarn, pipeline.StageCDXList, "could not update probe cache in_crawl: "+err.Error())
		}
		return fmt.Sprintf("%s: 0 records in CDX", job.Domain), nil
	}

	// ---- WARC segment list ----------------------------------------------
	c.setStage(ctx, job.ID, pipeline.StageWARCList)
	if err := c.checkCancel(ctx, job.ID); err != nil {
		return "", err
	}

	segments, err := pipeline.BuildWARCList(ctx, c.cfg, lg, crawl, job.Domain, "")
	if err != nil {
		return "", fmt.Errorf("building the segment list for %s: %w", job.Domain, err)
	}
	total := len(segments)
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{SegmentsTotal: &total})
	c.noteDBWrite()

	if total == 0 {
		lg.Log(pipeline.LevelWarn, pipeline.StageWARCList, "no segments to download — nothing to import")
		return fmt.Sprintf("%s: 0 segments", job.Domain), nil
	}

	// ---- Download + Ingest (batched) ------------------------------------
	// Load the output directory ONCE into a filename set (O(1) lookup), then
	// iterate batches. Batches where every file is already on disk are skipped
	// entirely (no download, no ingest). Batches with any missing file go
	// through DownloadBatch, which stats only those N files, then ingest.
	// No directory re-scan between batches.

	outDir := c.cfg.WARCDir(crawl, job.Domain)
	existing, existErr := pipeline.LoadExistingSet(outDir)
	if existErr != nil {
		return "", fmt.Errorf("reading existing files in %s: %w", outDir, existErr)
	}
	if len(existing) > 0 {
		lg.Log(pipeline.LevelInfo, pipeline.StageDownload, fmt.Sprintf(
			"%d file(s) already on disk — scanning batches to resume", len(existing)))
	}

	// Set SegmentsTotal once from the actual segment count so the admin screen
	// shows the correct denominator throughout the job.
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{SegmentsTotal: &total})
	c.noteDBWrite()

	// Read the current docs_indexed from the DB so cumulative totals survive
	// across restarts. Failures here are non-fatal; we fall back to 0.
	var priorIndexed int
	_ = c.db.QueryRowContext(ctx,
		"SELECT COALESCE(docs_indexed, 0) FROM common_crawl_job WHERE id = ?", job.ID,
	).Scan(&priorIndexed)

	opts := pipeline.IngestOptions{Topic: job.Topic, Subcollection: crawl}
	if job.Topic == "" {
		opts.Resolver = pipeline.NewTopicResolver(c.db)
	}

	batchSize := c.ingestBatchSize
	var (
		dlTotalBytes   int64
		dlTotalElapsed time.Duration
		totalIndexed   int
		totalFailed    int
	)

	batchStart := 0
	for batchStart < total {
		if err := c.checkCancel(ctx, job.ID); err != nil {
			return "", err
		}

		batchEnd := batchStart + batchSize
		if job.MaxSegments > 0 && batchEnd > job.MaxSegments {
			batchEnd = job.MaxSegments
		}
		if batchEnd > total {
			batchEnd = total
		}

		batch := segments[batchStart:batchEnd]

		// Skip batches where every file is already on disk — these were
		// downloaded and ingested in a prior run.
		if pipeline.BatchAllPresent(batch, outDir, existing) {
			batchStart = batchEnd
			done := batchStart
			_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{SegmentsDone: &done})
			c.noteDBWrite()
			continue
		}

		c.setStage(ctx, job.ID, pipeline.StageDownload)
		dl, paths, dlErr := pipeline.DownloadBatch(ctx, c.cfg, lg, outDir, batch,
			c.progressWriter(ctx, job.ID))
		dlTotalBytes += dl.TotalBytes
		dlTotalElapsed += dl.Elapsed
		batchStart = batchEnd
		done := batchStart
		_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{SegmentsDone: &done})
		c.noteDBWrite()
		if dlErr != nil {
			return "", fmt.Errorf("downloading segments for %s: %w", job.Domain, dlErr)
		}
		lg.Log(pipeline.LevelInfo, pipeline.StageDownload, fmt.Sprintf(
			"position: %s of %s segments done (%.1f%%)",
			pipeline.FormatInt(batchStart), pipeline.FormatInt(total), float64(batchStart)/float64(total)*100))

		if len(paths) > 0 {
			c.setStage(ctx, job.ID, pipeline.StageIngest)
			batchOpts := opts
			batchOpts.ExplicitFiles = paths
			ing, ingErr := pipeline.IngestToSolr(ctx, c.cfg, lg, crawl, job.Domain, batchOpts,
				c.progressWriter(ctx, job.ID))
			totalIndexed += ing.Indexed
			totalFailed += ing.Failed
			cumulative := priorIndexed + totalIndexed
			_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{
				DocsIndexed: &cumulative,
				DocsFailed:  &totalFailed,
			})
			c.noteDBWrite()
			if ingErr != nil {
				return "", fmt.Errorf("indexing %s: %w", job.Domain, ingErr)
			}
			lg.Log(pipeline.LevelInfo, pipeline.StageIngest, fmt.Sprintf(
				"batch complete: %d indexed this pass (%s total across all runs)",
				ing.Indexed, pipeline.FormatInt(priorIndexed+totalIndexed)))
		}

		if job.MaxSegments > 0 && batchStart >= job.MaxSegments {
			break
		}
	}

	if dlTotalBytes == 0 && len(existing) == 0 {
		return "", fmt.Errorf("no segments were downloaded for %s", job.Domain)
	}

	// ---- Summary ---------------------------------------------------------
	totalElapsed := time.Since(jobStart)
	var dlSpeed string
	if dlTotalElapsed.Seconds() > 0 && dlTotalBytes > 0 {
		mbps := float64(dlTotalBytes) / dlTotalElapsed.Seconds() / 1e6
		dlSpeed = fmt.Sprintf("%.2f GB @ %.2f MB/s", float64(dlTotalBytes)/1e9, mbps)
	} else {
		dlSpeed = fmt.Sprintf("%d segments (skipped/cached)", len(existing))
	}
	lg.Log(pipeline.LevelInfo, "", fmt.Sprintf(
		"=== summary: probe %s | cdx_list %s | download+ingest %s (%s) | total %s — %d indexed, %d failed ===",
		pipeline.FormatDuration(probeElapsed),
		pipeline.FormatDuration(cdxElapsed),
		pipeline.FormatDuration(dlTotalElapsed),
		dlSpeed,
		pipeline.FormatDuration(totalElapsed),
		totalIndexed, totalFailed,
	))

	if totalFailed > 0 {
		lg.Log(pipeline.LevelWarn, pipeline.StagePartial,
			fmt.Sprintf("%d segment(s) had errors — %d indexed, %d failed", totalFailed, totalIndexed, totalFailed))
		c.setStage(ctx, job.ID, pipeline.StagePartial)
	}
	return fmt.Sprintf("%s in %s: %d indexed, %d failed", job.Domain, crawl, totalIndexed, totalFailed), nil
}

// runCDXVerifyJob runs probe + CDX listing only. If the listing returns 0
// records the domain is marked not-in-crawl; otherwise the count is stored on
// the probe cache row. No WARC segments are downloaded.
func (c *worker) runCDXVerifyJob(ctx context.Context, job *jobstore.Job, lg pipeline.Logger) (string, error) {
	crawl, err := c.resolveCrawl(ctx, job, lg)
	if err != nil {
		return "", err
	}

	probeRes, err := c.probeAndCache(ctx, job, lg, crawl, job.Domain)
	if err != nil {
		if strings.Contains(err.Error(), "is not present in") {
			lg.Log(pipeline.LevelInfo, pipeline.StageZeroPages, err.Error())
			c.setStage(ctx, job.ID, pipeline.StageZeroPages)
			return fmt.Sprintf("%s not in %s", job.Domain, crawl), nil
		}
		return "", err
	}

	c.setStage(ctx, job.ID, pipeline.StageCDXList)
	if err := c.checkCancel(ctx, job.ID); err != nil {
		return "", err
	}

	records, err := pipeline.ListCDX(ctx, c.cfg, lg, crawl, job.Domain, c.progressWriter(ctx, job.ID))
	if err != nil {
		return "", fmt.Errorf("listing the index for %s: %w", job.Domain, err)
	}
	n := int64(records)
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{CDXRecords: &n})
	c.noteDBWrite()

	if records == 0 {
		lg.Log(pipeline.LevelWarn, pipeline.StageZeroPages, "no HTML pages found in CDX listing for "+job.Domain+" — marking not in crawl")
		c.setStage(ctx, job.ID, pipeline.StageZeroPages)
		if err := c.store.MarkProbeCacheNotInCrawl(ctx, crawl, job.Domain); err != nil {
			lg.Log(pipeline.LevelWarn, pipeline.StageZeroPages, "could not update probe cache in_crawl: "+err.Error())
		}
		return fmt.Sprintf("%s in %s: 0 records", job.Domain, crawl), nil
	}

	if err := c.store.UpdateProbeCacheCDXRecords(ctx, crawl, job.Domain, n); err != nil {
		lg.Log(pipeline.LevelWarn, pipeline.StageCDXList, "could not update probe cache cdx_records: "+err.Error())
	}
	return fmt.Sprintf("%s in %s: %d block(s), %d record(s)", job.Domain, crawl, probeRes.Blocks, records), nil
}

// runImportURLJob collects a single exact URL: CDX lookup, one segment
// download, one document ingested. job.Domain is the normalised host (used for
// the WARC directory layout and topic resolution); job.URL is the exact page.
func (c *worker) runImportURLJob(ctx context.Context, job *jobstore.Job, lg pipeline.Logger) (string, error) {
	crawl, err := c.resolveCrawl(ctx, job, lg)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(job.URL) == "" {
		return "", errors.New("no URL supplied for import_url")
	}

	if _, err := c.probeAndCache(ctx, job, lg, crawl, job.Domain); err != nil {
		return "", err
	}

	// ---- CDX lookup -------------------------------------------------------
	c.setStage(ctx, job.ID, pipeline.StageCDXList)
	if err := c.checkCancel(ctx, job.ID); err != nil {
		return "", err
	}

	seg, err := pipeline.ListCDXForURL(ctx, c.cfg, lg, crawl, job.URL)
	if err != nil {
		return "", fmt.Errorf("looking up %s: %w", job.URL, err)
	}
	n := int64(1)
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{CDXRecords: &n})
	c.noteDBWrite()

	// ---- Download ----------------------------------------------------------
	c.setStage(ctx, job.ID, pipeline.StageDownload)
	if err := c.checkCancel(ctx, job.ID); err != nil {
		return "", err
	}

	path, err := pipeline.DownloadOneSegment(ctx, c.cfg, lg, crawl, job.Domain, seg)
	if err != nil {
		return "", fmt.Errorf("downloading %s: %w", job.URL, err)
	}
	one := 1
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{SegmentsTotal: &one, SegmentsDone: &one})
	c.noteDBWrite()

	// ---- Ingest --------------------------------------------------------------
	c.setStage(ctx, job.ID, pipeline.StageIngest)
	if err := c.checkCancel(ctx, job.ID); err != nil {
		return "", err
	}

	opts := pipeline.IngestOptions{Topic: job.Topic, Subcollection: crawl}
	if job.Topic == "" {
		opts.Resolver = pipeline.NewTopicResolver(c.db)
	}

	ingestErr := pipeline.IngestOneSegment(ctx, c.cfg, lg, path, opts)
	indexed, failed := 0, 0
	if ingestErr != nil {
		failed = 1
	} else {
		indexed = 1
	}
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{DocsIndexed: &indexed, DocsFailed: &failed})
	c.noteDBWrite()

	if ingestErr != nil {
		return "", fmt.Errorf("indexing %s: %w", job.URL, ingestErr)
	}
	return fmt.Sprintf("%s indexed", job.URL), nil
}

// runRetopicJob rewrites the topic on documents already in the index.
func (c *worker) runRetopicJob(ctx context.Context, job *jobstore.Job, lg pipeline.Logger) (string, error) {
	c.setStage(ctx, job.ID, pipeline.StageRetopic)

	if strings.TrimSpace(job.Topic) == "" {
		return "", errors.New("no topic supplied for the rewrite")
	}

	// Admin marks an "and all subdomains" job by queueing the domain as "*.host".
	host := job.Domain
	subdomains := strings.HasPrefix(host, "*.")
	host = strings.TrimPrefix(host, "*.")

	// Topic "auto" = re-topic each page: read every Solr document under the
	// target, classify its own text, apply the multi-topic domain rules.
	if job.Topic == pipeline.ReclassifyTopic {
		if c.db == nil {
			return "", errors.New("re-topic each page needs the database (classifier, multi-topic domains)")
		}
		res, err := pipeline.Reclassify(ctx, c.cfg, lg, c.db, pipeline.ReclassifyOptions{
			Host:       host,
			Subdomains: subdomains,
			URLPrefix:  job.URL,
		}, c.progressWriter(ctx, job.ID))
		changed := res.Changed
		_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{DocsIndexed: &changed})
		c.noteDBWrite()
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s: %d page(s) classified, %d changed (%d from partition/backup), %d unchanged, %d unsure, %d partition(s) learned",
			job.Domain, res.Matched, res.Changed, res.Fallback, res.Unchanged, res.Unsure, res.Learned), nil
	}

	res, err := pipeline.Retopic(ctx, c.cfg, lg, pipeline.RetopicOptions{
		Host:       host,
		Subdomains: subdomains,
		URLPrefix:  job.URL,
		NewTopic:  job.Topic,
		// Only documents that came in unlabelled are rewritten, so a topic set
		// by hand is never clobbered by a later bulk run.
		OnlyCurrentTopic: pipeline.NoTopic,
	}, c.progressWriter(ctx, job.ID))

	rewritten := res.Rewritten
	_ = c.store.UpdateCounters(ctx, job.ID, jobstore.Counters{DocsIndexed: &rewritten})
	c.noteDBWrite()

	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: %d rewritten to %q", job.Domain, res.Rewritten, job.Topic), nil
}

// ---------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------

// resolveCrawl returns the job's crawl, resolving the latest one and writing it
// back when the job was queued without it. Pinning it at claim time means a
// job that runs across a Common Crawl release still uses one crawl throughout.
func (c *worker) resolveCrawl(ctx context.Context, job *jobstore.Job, lg pipeline.Logger) (string, error) {
	if job.CrawlID != "" {
		return job.CrawlID, nil
	}
	crawl, err := pipeline.LatestCrawlID(ctx, c.cfg, lg)
	if err != nil {
		return "", fmt.Errorf("could not determine the latest crawl: %w", err)
	}
	if err := c.store.SetCrawlID(ctx, job.ID, crawl); err != nil {
		c.logger.Printf("job %d: could not record the crawl id: %v", job.ID, err)
	}
	job.CrawlID = crawl
	lg.Log(pipeline.LevelInfo, "", "using crawl "+crawl)
	return crawl, nil
}

func (c *worker) setStage(ctx context.Context, jobID uint64, stage string) {
	c.mu.Lock()
	c.currentStage = stage
	c.mu.Unlock()

	if err := c.store.SetStage(ctx, jobID, stage); err != nil {
		c.logger.Printf("job %d: could not record stage %s: %v", jobID, stage, err)
		return
	}
	c.noteDBWrite()
}

// checkCancel stops a job that Admin asked to cancel while the control API was
// unreachable. Checked at stage boundaries, which is why the API path exists
// for anything faster.
func (c *worker) checkCancel(ctx context.Context, jobID uint64) error {
	cancelled, err := c.store.IsCancelRequested(ctx, jobID)
	if err != nil {
		// Not being able to read the flag is not a reason to abandon the job.
		c.logger.Printf("job %d: cancel check failed: %v", jobID, err)
		return nil
	}
	if cancelled {
		return context.Canceled
	}
	return nil
}

// jobLogger writes pipeline log lines into common_crawl_job_log.
func (c *worker) jobLogger(ctx context.Context, jobID uint64) pipeline.Logger {
	return pipeline.LogFunc(func(level, stage, message string) {
		// Always mirror to the process log — if the database is the thing that
		// is broken, this is the only place the message survives.
		c.logger.Printf("job %d [%s/%s] %s", jobID, level, stage, message)

		// Use a detached context: a cancelled job must still be able to record
		// why it stopped.
		writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := c.store.AppendLog(writeCtx, jobID, level, stage, message); err != nil {
			c.logger.Printf("job %d: log write failed: %v", jobID, err)
			return
		}
		c.noteDBWrite()
	})
}

// progressWriter turns stage progress into throttled counter writes.
func (c *worker) progressWriter(ctx context.Context, jobID uint64) pipeline.ProgressFunc {
	last := time.Now()
	return func(p pipeline.Progress) {
		if time.Since(last) < progressWriteInterval {
			return
		}
		last = time.Now()

		var counters jobstore.Counters
		switch p.Stage {
		case pipeline.StageDownload:
			done := p.Done
			counters.SegmentsDone = &done
		case pipeline.StageIngest, pipeline.StageRetopic:
			done := p.Done
			counters.DocsIndexed = &done
		default:
			// The listing stages report partitions, which have no counter of
			// their own — the log line is the progress signal there.
			return
		}

		if err := c.store.UpdateCounters(ctx, jobID, counters); err != nil {
			c.logger.Printf("job %d: progress write failed: %v", jobID, err)
			return
		}
		c.noteDBWrite()
	}
}

// firstLine trims a multi-line error down for error_text, which is a summary
// column — the full text is already in the log.
func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return strings.TrimSpace(s[:i])
	}
	return strings.TrimSpace(s)
}
