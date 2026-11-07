// collectionrunner.go - dedicated claim loop and runner for collection jobs.
//
// A collection takes one seed URL, reads its outlinks (depth 1), keeps the ones
// on the same registrable domain, resolves each against the newest Common Crawl
// archives that hold a usable capture, then fetches and indexes what it found.
// Progress and pass/fail stats are written to common_crawl_collection,
// common_crawl_collection_url and common_crawl_collection_log, which the Admin
// collection pages read.
//
// The URLs are known in advance, so the work is batched the way a domain import
// is: one pass per archive to resolve them (pipeline.ResolveAll), then the
// resolved captures are downloaded with pipeline.DownloadBatch (sorted, coalesced
// Range requests, concurrent) and indexed with pipeline.IngestToSolr.
//
// Its own queue and its own loop, kept apart from the import loop the same way
// import_url and retopic are, so a long domain import never holds one up.
package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

const (
	// collectionRawLinkLimit caps how many anchors are read off the seed page
	// before the same-domain filter and the max_urls cap are applied. It must be
	// well above max_urls, because most links on a big page leave the domain.
	collectionRawLinkLimit = 20000

	// collectionChunkSegments is how many segments of one archive are downloaded
	// and then indexed as one pass. Matches the domain import's batch size
	// (COMMON_CRAWL_INGEST_BATCH_SIZE); logs showed 250 coalesced no better.
	collectionChunkSegments = 25

	// collectionDepthAuto is the depth value for "whole domain if it is small
	// enough, otherwise the seed page and its outlinks".
	collectionDepthAuto = 2

	// collectionOutlinkCap caps the outlinks collected when a domain is too large
	// to collect whole and the collection falls back to the seed and its links.
	collectionOutlinkCap = 2000

	// collectionCancelPoll is how often a running collection looks for Admin's
	// Stop flag.
	collectionCancelPoll = 3 * time.Second

	// collectionDownloadRounds is how many times an archive's segments are tried:
	// the first pass plus retry passes over the segments that failed.
	collectionDownloadRounds = 3

	collectionRateLimitAttempts = 3
	collectionRateLimitBackoff  = 30 * time.Second
)

// runCollectionClaimLoop claims only collection jobs, independent of every
// other loop.
func (c *worker) runCollectionClaimLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	c.drainCollectionQueue(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.collectionWake:
			c.drainCollectionQueue(ctx)
		case <-ticker.C:
			c.drainCollectionQueue(ctx)
		}
	}
}

func (c *worker) drainCollectionQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if c.isDraining() || !c.isEnabled() || !c.canRunCollection() {
			return
		}
		c.mu.Lock()
		diskFull := c.diskFull
		c.mu.Unlock()
		if diskFull {
			return
		}

		col, err := c.store.ClaimNextCollection(ctx, c.workerID)
		if err != nil {
			c.logger.Printf("collection claim failed: %v", err)
			return
		}
		if col == nil {
			return
		}

		jobErr := c.runCollectionTracked(ctx, col)

		// Pause before the next collection, as the import loop does between jobs,
		// so back-to-back collections do not hit Common Crawl without a break.
		c.applyCollectionPacing(jobErr)
		if !c.sleepCollectionPacing(ctx) {
			return
		}
	}
}

// applyCollectionPacing adjusts the pause before the next collection the same
// way applyJobPacing does for imports: a Common Crawl rate limit doubles it
// (capped at jobPacingCap), anything else decays it back toward jobPacingBase.
// The base is COMMON_CRAWL_JOB_PACING_SECONDS, shared with the import loop. The
// delay itself is separate from the import loop's, because the two loops run in
// different goroutines. Only the collection loop touches collectionPacingDelay.
func (c *worker) applyCollectionPacing(jobErr error) {
	if errors.Is(jobErr, pipeline.ErrRateLimited) {
		if c.collectionPacingDelay < c.jobPacingBase {
			c.collectionPacingDelay = c.jobPacingBase
		} else {
			c.collectionPacingDelay *= 2
			if c.collectionPacingDelay > jobPacingCap {
				c.collectionPacingDelay = jobPacingCap
			}
		}
		c.logger.Printf("rate limited by Common Crawl; pausing %s before the next collection", c.collectionPacingDelay)
		return
	}
	if c.collectionPacingDelay > c.jobPacingBase {
		c.collectionPacingDelay /= 2
		if c.collectionPacingDelay < c.jobPacingBase {
			c.collectionPacingDelay = c.jobPacingBase
		}
	}
}

// sleepCollectionPacing pauses for collectionPacingDelay before the next claim,
// returning false if the context was cancelled first.
func (c *worker) sleepCollectionPacing(ctx context.Context) bool {
	if c.collectionPacingDelay <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(c.collectionPacingDelay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// kickCollection wakes the collection claim loop.
func (c *worker) kickCollection() {
	select {
	case c.collectionWake <- struct{}{}:
	default:
	}
}

// canRunCollection reports whether this worker should claim collections.
func (c *worker) canRunCollection() bool {
	c.configMu.RLock()
	caps := c.capabilities
	c.configMu.RUnlock()
	if caps == nil {
		return true
	}
	for _, t := range caps {
		if t == jobstore.TypeCollection {
			return true
		}
	}
	return false
}

// collectionRun carries the state of one running collection: the stage, the
// pass/fail counters, and the loggers that write to the collection log.
type collectionRun struct {
	c     *worker
	ctx   context.Context
	col   *jobstore.Collection
	stage string
	stats jobstore.CollectionCounters

	lastWrite time.Time
}

// logf writes one line to the process log and the collection log.
func (r *collectionRun) logf(level, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	r.c.logger.Printf("collection %d [%s/%s] %s", r.col.ID, level, r.stage, msg)

	// Detached context: a cancelled collection must still record why it stopped.
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.c.store.CollectionAppendLog(wctx, r.col.ID, level, r.stage, msg); err != nil {
		r.c.logger.Printf("collection %d: log write failed: %v", r.col.ID, err)
		return
	}
	r.c.noteDBWrite()
}

// pipelineLogger adapts the shared pipeline's logger to the collection log. The
// pipeline names its own stages (cdx_list, download, ingest), which are not
// values of the collection stage column, so the collection's current stage is
// used instead.
func (r *collectionRun) pipelineLogger() pipeline.Logger {
	return pipeline.LogFunc(func(level, _ string, message string) {
		r.logf(level, "%s", message)
	})
}

func (r *collectionRun) setStage(stage string) {
	r.stage = stage
	if err := r.c.store.CollectionSetStage(r.ctx, r.col.ID, stage); err != nil {
		r.c.logger.Printf("collection %d: could not record stage %s: %v", r.col.ID, stage, err)
		return
	}
	r.c.noteDBWrite()
}

// flush writes the counters. Throttled like the other runners unless force is set.
func (r *collectionRun) flush(force bool) {
	if !force && time.Since(r.lastWrite) < progressWriteInterval {
		return
	}
	r.lastWrite = time.Now()
	if err := r.c.store.CollectionWriteCounters(r.ctx, r.col.ID, r.stats); err != nil {
		r.c.logger.Printf("collection %d: counter write failed: %v", r.col.ID, err)
		return
	}
	r.c.noteDBWrite()
}

// checkCancel stops a collection that Admin asked to cancel.
func (r *collectionRun) checkCancel() error {
	cancelled, err := r.c.store.CollectionIsCancelRequested(r.ctx, r.col.ID)
	if err != nil {
		r.c.logger.Printf("collection %d: cancel check failed: %v", r.col.ID, err)
		return nil
	}
	if cancelled {
		return context.Canceled
	}
	return nil
}

// retryRateLimit runs fn, and when Common Crawl rate-limits it waits and tries
// again a few times before giving up on the whole collection.
func (r *collectionRun) retryRateLimit(what string, fn func() error) error {
	var err error
	for attempt := 1; attempt <= collectionRateLimitAttempts; attempt++ {
		err = fn()
		if !errors.Is(err, pipeline.ErrRateLimited) {
			return err
		}
		if attempt == collectionRateLimitAttempts {
			break
		}
		wait := collectionRateLimitBackoff * time.Duration(attempt)
		r.logf(pipeline.LevelWarn, "rate limited during %s, waiting %s before retry %d of %d",
			what, wait, attempt+1, collectionRateLimitAttempts)
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case <-time.After(wait):
		}
	}
	return err
}

// markRow records a per-URL outcome. A failed write is logged, not fatal.
func (r *collectionRun) markRow(t collectionTarget, outcome, detail string) {
	err := r.c.store.CollectionUpdateURL(r.ctx, jobstore.CollectionURL{
		ID: t.rowID, CollectionID: r.col.ID, URL: t.url, Outcome: outcome, Detail: detail,
	})
	if err != nil {
		r.c.logger.Printf("collection %d: could not record %s for %s: %v", r.col.ID, outcome, t.url, err)
	}
}

// collectionRetryWait is how long to wait before download round `round` (2 or
// 3). DownloadBatch cools a failed 5xx range down for 1 minute, doubling with
// each further failure (computeCooldown in pipeline/download.go), and skips it
// until then. So round 2 waits just over 1 minute and round 3 just over 2.
func collectionRetryWait(round int) time.Duration {
	return time.Minute<<uint(round-2) + 10*time.Second
}

// collectionTarget is a URL that resolved to a capture and is ready to fetch.
type collectionTarget struct {
	rowID   uint64
	url     string
	crawlID string
	seg     pipeline.Segment
	isSeed  bool
}

// runCollectionTracked wraps runCollectionJob with its own cancel tracking and
// the final state write, the same shape as runImportURLJobTracked. The returned
// error is nil for a clean finish or a cancellation, and the underlying error for
// a failure, so the caller can tell a Common Crawl rate limit from any other.
func (c *worker) runCollectionTracked(ctx context.Context, col *jobstore.Collection) error {
	jobCtx, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	c.collectionCurrentJob = col.ID
	c.collectionCancelCurrent = cancel
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.collectionCurrentJob = 0
		c.collectionCancelCurrent = nil
		c.mu.Unlock()
	}()

	// Admin's Stop button only sets the cancelling flag in the database. Watching
	// it here, not just at stage boundaries, ends a lookup or a download within a
	// few seconds, wherever the collection is.
	go func() {
		t := time.NewTicker(collectionCancelPoll)
		defer t.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-t.C:
				if stopped, err := c.store.CollectionIsCancelRequested(jobCtx, col.ID); err == nil && stopped {
					cancel()
					return
				}
			}
		}
	}()

	run := &collectionRun{c: c, ctx: jobCtx, col: col, stage: jobstore.CollStageSeedLookup}
	run.logf(pipeline.LevelInfo, "starting collection of %s (depth %d, max %d URLs) on %s",
		col.SeedURL, col.Depth, col.MaxURLs, c.workerID)

	summary, err := c.runCollectionJob(run)

	if errors.Is(err, context.Canceled) || jobCtx.Err() != nil {
		run.flush(true)
		run.logf(pipeline.LevelWarn, "collection cancelled")
		if merr := c.store.CollectionMarkCancelled(context.Background(), col.ID); merr != nil {
			c.logger.Printf("collection %d: could not mark cancelled: %v", col.ID, merr)
		}
		return nil
	}

	run.flush(true)

	if err != nil {
		run.logf(pipeline.LevelError, "%s", err.Error())
		if ferr := c.store.CollectionFail(context.Background(), col.ID, firstLine(err.Error())); ferr != nil {
			c.logger.Printf("collection %d: could not mark failed: %v", col.ID, ferr)
		}
		c.logger.Printf("collection %d: failed: %v", col.ID, err)
		return err
	}

	run.logf(pipeline.LevelInfo, "finished on %s. %s", c.workerID, summary)
	if ferr := c.store.CollectionFinish(context.Background(), col.ID); ferr != nil {
		c.logger.Printf("collection %d: could not mark done: %v", col.ID, ferr)
	}
	c.logger.Printf("collection %d: done", col.ID)
	return nil
}

// collectionRecentArchives is how many of the newest archives a collection always
// uses. Beyond those it uses the newest archive of each other year.
const collectionRecentArchives = 4

// collectionArchives returns the archives a URL is looked up in. From the
// archives that have a cluster.idx on disk it takes the newest
// collectionRecentArchives, plus the newest archive of every other year, so the
// block indexes held in memory stay near 10 instead of all of them. Nothing is
// downloaded, so an archive without its block index on disk is not used.
func (c *worker) collectionArchives(run *collectionRun) ([]string, error) {
	all, err := pipeline.CrawlIDs(run.ctx, c.cfg, run.pipelineLogger())
	if err != nil {
		return nil, fmt.Errorf("could not list the Common Crawl archives: %w", err)
	}
	onDisk := pipeline.OnDiskCrawls(c.cfg, all)
	if len(onDisk) == 0 {
		return nil, fmt.Errorf("no archive has a cluster.idx on disk under %s", c.cfg.ClusterIdxBaseDir)
	}
	chosen := pipeline.SelectCollectionArchives(onDisk, collectionRecentArchives)
	run.logf(pipeline.LevelInfo, "using %d of the %d archive(s) on disk: %v", len(chosen), len(onDisk), chosen)
	return chosen, nil
}

// runCollectionJob executes one collection: seed lookup, seed fetch, outlink
// extraction, batched resolve, then batched fetch and index.
//
// The collection fails only when the seed itself cannot be found, fetched or
// indexed, or when Common Crawl keeps rate-limiting. Any other URL that cannot
// be collected is an outcome on its row and a count on the parent, not a
// failure of the run.
func (c *worker) runCollectionJob(run *collectionRun) (string, error) {
	ctx := run.ctx
	col := run.col
	lg := run.pipelineLogger()

	crawls, err := c.collectionArchives(run)
	if err != nil {
		return "", err
	}

	// ---- Whole domain, when it is small enough ------------------------------
	if col.Depth >= collectionDepthAuto {
		done, summary, err := c.runDomainCollection(run, crawls)
		if err != nil {
			return "", err
		}
		if done {
			return summary, nil
		}
		// Too large to collect whole: carry on with the seed and its outlinks.
	}

	outlinkCap := col.MaxURLs
	if col.Depth >= collectionDepthAuto {
		outlinkCap = collectionOutlinkCap
	}

	// ---- Seed lookup ------------------------------------------------------
	run.setStage(jobstore.CollStageSeedLookup)
	run.logf(pipeline.LevelInfo, "looking up the seed in %d archive(s), newest first: %v", len(crawls), crawls)

	var seedRes pipeline.ResolvedURL
	if err := run.retryRateLimit("seed lookup", func() error {
		var e error
		seedRes, e = pipeline.ResolveSeed(ctx, c.cfg, lg, crawls, col.SeedURL)
		return e
	}); err != nil {
		return "", fmt.Errorf("looking up the seed %s: %w", col.SeedURL, err)
	}

	seedRow := jobstore.CollectionURL{
		CollectionID: col.ID, URL: col.SeedURL, IsSeed: true, Outcome: seedRes.Outcome,
		CaptureStatus: seedRes.Status, Detail: seedRes.Detail,
	}
	if seedRes.Outcome == pipeline.CollectionResolved {
		seedRow.CrawlID = seedRes.CrawlID
		seedRow.CaptureTimestamp = seedRes.Segment.Timestamp
		seedRow.WARCFilename = seedRes.Segment.Filename
		seedRow.WARCOffset = seedRes.Segment.Offset
		seedRow.WARCLength = seedRes.Segment.Length
	}
	seedID, err := c.store.CollectionInsertURL(ctx, seedRow)
	if err != nil {
		return "", err
	}

	if seedRes.Outcome != pipeline.CollectionResolved {
		run.stats.ResolvedMissing++
		run.flush(true)
		return "", fmt.Errorf("the seed %s was not found in the archives checked (%s: %s)",
			col.SeedURL, seedRes.Outcome, seedRes.Detail)
	}
	run.stats.ResolvedFound++
	if err := c.store.CollectionSetSeedArchive(ctx, col.ID, seedRes.CrawlID, seedRes.Segment.Timestamp); err != nil {
		run.logf(pipeline.LevelWarn, "could not record the seed archive: %v", err)
	}
	run.logf(pipeline.LevelInfo, "seed found in %s (captured %s)", seedRes.CrawlID, seedRes.Segment.Timestamp)
	run.flush(true)

	targets := []collectionTarget{{
		rowID: seedID, url: col.SeedURL, crawlID: seedRes.CrawlID, seg: seedRes.Segment, isSeed: true,
	}}

	// ---- Seed fetch -------------------------------------------------------
	if err := run.checkCancel(); err != nil {
		return "", err
	}
	run.setStage(jobstore.CollStageSeedFetch)

	seedHost := pipeline.NormalizeToDomain(col.SeedURL)
	var seedPath string
	if err := run.retryRateLimit("seed download", func() error {
		var e error
		seedPath, e = pipeline.DownloadOneSegment(ctx, c.cfg, lg, seedRes.CrawlID, seedHost, seedRes.Segment)
		return e
	}); err != nil {
		return "", fmt.Errorf("downloading the seed: %w", err)
	}

	// ---- Outlinks and resolve --------------------------------------------
	if col.Depth >= 1 {
		if err := run.checkCancel(); err != nil {
			return "", err
		}
		run.setStage(jobstore.CollStageOutlinkExtract)

		_, links, err := pipeline.SeedOutlinks(seedPath, collectionRawLinkLimit)
		if err != nil {
			return "", err
		}
		// Filter without a cap first. When more links qualify than the cap allows,
		// the best ones are collected (nav over footer, shallow over deep, junk
		// last) instead of the first N in page order. The seed's outlinks in Solr
		// are not touched either way.
		f := pipeline.FilterOutlinks(col.SeedURL, links, col.SameDomainOnly, 0)
		if outlinkCap > 0 && len(f.Kept) > outlinkCap {
			total := len(f.Kept)
			picked, perr := pipeline.SeedPickedOutlinks(seedPath, outlinkCap)
			if perr != nil {
				run.logf(pipeline.LevelWarn, "could not rank the seed's links, using page order: %v", perr)
			}
			f.Kept = pipeline.PrioritizeOutlinks(f.Kept, picked, outlinkCap)
			f.DroppedCap = total - len(f.Kept)
			run.logf(pipeline.LevelInfo, "ranked the seed's links: %d picked from the page structure, cap %d of %d", len(picked), outlinkCap, total)
		}
		run.stats.OutlinksFound = len(links)
		run.stats.OutlinksKept = len(f.Kept)
		run.stats.DroppedFilter = f.DroppedFilter
		run.stats.DroppedCap = f.DroppedCap
		run.logf(pipeline.LevelInfo, "%d outlink(s) on the seed page: %d kept, %d dropped by the domain filter or as duplicates, %d dropped by the %d URL cap",
			len(links), len(f.Kept), f.DroppedFilter, f.DroppedCap, outlinkCap)
		run.flush(true)

		if err := run.checkCancel(); err != nil {
			return "", err
		}
		resolved, err := c.collectionResolve(run, crawls, f.Kept)
		if err != nil {
			return "", err
		}
		targets = append(targets, resolved...)
	}

	// ---- Fetch and index --------------------------------------------------
	if err := run.checkCancel(); err != nil {
		return "", err
	}
	seedErr := c.collectionFetchAndIndex(run, targets)
	if errors.Is(seedErr, context.Canceled) {
		return "", seedErr
	}

	run.flush(true)
	summary := fmt.Sprintf("%d URL(s): %d found, %d not in Common Crawl, %d indexed, %d failed",
		run.stats.OutlinksKept+1, run.stats.ResolvedFound, run.stats.ResolvedMissing,
		run.stats.DocsIndexed, run.stats.FetchedFailed+run.stats.DocsFailed)
	if seedErr != nil {
		return "", fmt.Errorf("the seed was not indexed: %w", seedErr)
	}
	return summary, nil
}

// runDomainCollection collects a whole domain from every archive that has a
// block index on disk, when the domain is small enough. It reports done=false,
// with no error, when the domain is too large, and the caller then collects the
// seed page and its outlinks instead.
//
// Small enough means no archive's estimated record count for the host is over
// col.MaxURLs. The estimate comes from the block index in memory (about 3,000
// records per block), so it costs no network request.
//
// The page set is the union of the archives' HTML 200 captures, each page taken
// from the newest archive that has it, filled newest archive first up to
// col.MaxURLs. The pages are then fetched and indexed in batches like a domain
// import.
func (c *worker) runDomainCollection(run *collectionRun, crawls []string) (bool, string, error) {
	ctx := run.ctx
	col := run.col
	lg := run.pipelineLogger()

	host := pipeline.NormalizeToDomain(col.SeedURL)
	if host == "" {
		return false, "", fmt.Errorf("could not take a host name from %s", col.SeedURL)
	}

	// ---- Size check -------------------------------------------------------
	run.setStage(jobstore.CollStageResolve)
	run.logf(pipeline.LevelInfo, "checking how large %s is in %d archive(s) on disk", host, len(crawls))

	biggest, biggestCrawl := 0, ""
	for _, crawl := range crawls {
		est, err := pipeline.HostEstimatedRecords(c.cfg, crawl, host)
		if err != nil {
			run.logf(pipeline.LevelWarn, "%s: could not estimate the size: %v", crawl, err)
			continue
		}
		if est > 0 {
			run.logf(pipeline.LevelInfo, "%s: about %d record(s)", crawl, est)
		}
		if est > biggest {
			biggest, biggestCrawl = est, crawl
		}
	}
	if biggest > col.MaxURLs {
		run.logf(pipeline.LevelWarn,
			"%s is too large to collect whole: about %d records in %s, over the %d page limit. Collecting the seed page and its same-domain outlinks instead, up to %d.",
			host, biggest, biggestCrawl, col.MaxURLs, collectionOutlinkCap)
		return false, "", nil
	}

	// ---- List each archive --------------------------------------------------
	var per []pipeline.ArchivePages
	for _, crawl := range crawls {
		if err := run.checkCancel(); err != nil {
			return false, "", err
		}

		var pages []pipeline.ListedPage
		var reused bool
		err := run.retryRateLimit("CDX listing", func() error {
			var e error
			pages, reused, e = pipeline.ListedPages(ctx, c.cfg, lg, crawl, host)
			return e
		})
		if err != nil {
			if ctx.Err() != nil {
				return false, "", ctx.Err()
			}
			if errors.Is(err, pipeline.ErrRateLimited) {
				return false, "", fmt.Errorf("listing %s in %s: %w", host, crawl, err)
			}
			run.logf(pipeline.LevelWarn, "%s: listing failed, archive skipped: %v", crawl, err)
			continue
		}
		if len(pages) == 0 {
			continue
		}

		source := "listed from the archive"
		if reused {
			source = "existing listing"
		}
		run.logf(pipeline.LevelInfo, "%s: %d HTML page(s) (%s)", crawl, len(pages), source)
		per = append(per, pipeline.ArchivePages{CrawlID: crawl, Pages: pages})
	}
	if len(per) == 0 {
		return false, "", fmt.Errorf("%s has no HTML pages in any archive on disk", host)
	}

	// ---- Merge: each page from the newest archive that has it ---------------
	selected, ms := pipeline.MergeNewestWins(per, col.MaxURLs)
	run.logf(pipeline.LevelInfo, "%s", pipeline.SummariseMerge(selected, ms))
	for _, a := range per {
		run.logf(pipeline.LevelInfo, "taking %d page(s) from %s", ms.PerArchive[a.CrawlID], a.CrawlID)
	}
	if len(selected) == 0 {
		return false, "", fmt.Errorf("%s has no pages to collect", host)
	}

	run.stats.OutlinksFound = ms.Listed
	run.stats.OutlinksKept = len(selected)
	run.stats.DroppedFilter = ms.Duplicates
	run.stats.DroppedCap = ms.DroppedCap
	run.stats.ResolvedFound = len(selected)

	rows := make([]jobstore.CollectionURL, 0, len(selected))
	targets := make([]collectionTarget, 0, len(selected))
	for _, p := range selected {
		rows = append(rows, jobstore.CollectionURL{
			CollectionID: col.ID, URL: p.URL, Outcome: pipeline.CollectionResolved,
			CrawlID: p.CrawlID, CaptureTimestamp: p.Seg.Timestamp,
			WARCFilename: p.Seg.Filename, WARCOffset: p.Seg.Offset, WARCLength: p.Seg.Length,
		})
		targets = append(targets, collectionTarget{url: p.URL, crawlID: p.CrawlID, seg: p.Seg})
	}
	if err := c.store.CollectionInsertURLs(ctx, rows); err != nil {
		return false, "", err
	}
	run.flush(true)

	// ---- Fetch and index ----------------------------------------------------
	if err := run.checkCancel(); err != nil {
		return false, "", err
	}
	if err := c.collectionFetchAndIndex(run, targets); err != nil {
		return false, "", err
	}
	run.flush(true)

	summary := fmt.Sprintf("whole domain %s: %d page(s) from %d archive(s), %d indexed, %d failed",
		host, len(selected), len(per), run.stats.DocsIndexed, run.stats.FetchedFailed+run.stats.DocsFailed)
	return true, summary, nil
}

// collectionResolve looks every kept outlink up across the archives in one
// batched pass per archive (pipeline.ResolveAll), records the outcome on its
// row, and returns the ones that resolved to a capture. The rows are written as
// pending first so the Admin detail page lists them straight away.
func (c *worker) collectionResolve(run *collectionRun, crawls, urls []string) ([]collectionTarget, error) {
	ctx := run.ctx
	run.setStage(jobstore.CollStageResolve)
	run.logf(pipeline.LevelInfo, "resolving %d URL(s) against %d archive(s), newest first", len(urls), len(crawls))

	ids := make(map[string]uint64, len(urls))
	for _, u := range urls {
		id, err := c.store.CollectionInsertURL(ctx, jobstore.CollectionURL{CollectionID: run.col.ID, URL: u})
		if err != nil {
			run.logf(pipeline.LevelWarn, "could not record %s: %v", u, err)
			continue
		}
		ids[u] = id
	}

	var results map[string]pipeline.ResolvedURL
	if err := run.retryRateLimit("URL lookup", func() error {
		var e error
		results, e = pipeline.ResolveAll(ctx, c.cfg, run.pipelineLogger(), crawls, urls)
		return e
	}); err != nil {
		return nil, fmt.Errorf("resolving URLs: %w", err)
	}

	var out []collectionTarget
	for _, u := range urls {
		id, ok := ids[u]
		res, haveRes := results[u]
		if !ok || !haveRes {
			continue
		}

		row := jobstore.CollectionURL{
			ID: id, Outcome: res.Outcome, CaptureStatus: res.Status, Detail: res.Detail,
		}
		if res.Outcome == pipeline.CollectionResolved {
			row.CrawlID = res.CrawlID
			row.CaptureTimestamp = res.Segment.Timestamp
			row.WARCFilename = res.Segment.Filename
			row.WARCOffset = res.Segment.Offset
			row.WARCLength = res.Segment.Length
		}
		if err := c.store.CollectionUpdateURL(ctx, row); err != nil {
			run.logf(pipeline.LevelWarn, "could not record the result for %s: %v", u, err)
		}

		switch res.Outcome {
		case pipeline.CollectionResolved:
			run.stats.ResolvedFound++
			out = append(out, collectionTarget{rowID: id, url: u, crawlID: res.CrawlID, seg: res.Segment})
		case pipeline.CollectionRedirect:
			run.stats.SkippedRedirect++
		case pipeline.CollectionGone:
			run.stats.SkippedGone++
		default:
			run.stats.ResolvedMissing++
		}
	}

	run.flush(true)
	run.logf(pipeline.LevelInfo, "resolve finished: %d found, %d not in Common Crawl, %d redirect, %d gone",
		len(out), run.stats.ResolvedMissing, run.stats.SkippedRedirect, run.stats.SkippedGone)
	return out, nil
}

// collectionFetchAndIndex downloads and indexes every resolved target the way a
// domain import does: grouped by archive, sorted by WARC file and offset so
// neighbouring captures coalesce into single Range requests, downloaded
// concurrently by pipeline.DownloadBatch, then indexed by IngestToSolr in
// Solr-sized posts. Each chunk is one download pass plus one ingest pass.
//
// It returns the seed's error, if any, so the caller can fail the run for a seed
// that was not indexed. Any other URL's failure is only an outcome on its row.
func (c *worker) collectionFetchAndIndex(run *collectionRun, targets []collectionTarget) error {
	lg := run.pipelineLogger()
	run.setStage(jobstore.CollStageFetch)

	seedHost := pipeline.NormalizeToDomain(run.col.SeedURL)

	var resolver *pipeline.TopicResolver
	if run.col.Topic == "" {
		resolver = pipeline.NewTopicResolver(c.db)
	}

	// Group by archive, keeping the order archives first appear in (newest first).
	var order []string
	byCrawl := make(map[string][]collectionTarget)
	for _, t := range targets {
		if _, ok := byCrawl[t.crawlID]; !ok {
			order = append(order, t.crawlID)
		}
		byCrawl[t.crawlID] = append(byCrawl[t.crawlID], t)
	}
	run.logf(pipeline.LevelInfo, "fetching and indexing %d URL(s) from %d archive(s)", len(targets), len(order))

	var seedErr error
	for _, crawl := range order {
		group := byCrawl[crawl]
		sort.Slice(group, func(i, j int) bool {
			if group[i].seg.Filename != group[j].seg.Filename {
				return group[i].seg.Filename < group[j].seg.Filename
			}
			return group[i].seg.Offset < group[j].seg.Offset
		})

		// A segment that fails to download (an HTTP 503, say) is not retried
		// in place, which would stall every chunk behind a cooldown wait. It is
		// deferred and the archive's failures are retried together, after a
		// single wait, once the rest of the archive is done.
		pending := group
		for round := 1; round <= collectionDownloadRounds && len(pending) > 0; round++ {
			if round > 1 {
				wait := collectionRetryWait(round)
				run.logf(pipeline.LevelWarn, "archive %s: %d segment(s) failed, waiting %s for the server and the retry cooldown (round %d of %d)",
					crawl, len(pending), wait.Round(time.Second), round, collectionDownloadRounds)
				select {
				case <-run.ctx.Done():
					return run.ctx.Err()
				case <-time.After(wait):
				}
			}
			lastRound := round == collectionDownloadRounds

			var deferred []collectionTarget
			for start := 0; start < len(pending); start += collectionChunkSegments {
				if err := run.checkCancel(); err != nil {
					return err
				}
				end := start + collectionChunkSegments
				if end > len(pending) {
					end = len(pending)
				}

				missing, err := c.collectionChunk(run, lg, crawl, seedHost, resolver, pending[start:end], lastRound, &seedErr)
				if err != nil {
					return err
				}
				deferred = append(deferred, missing...)
				run.flush(true)
			}
			pending = deferred
		}
	}
	return seedErr
}

// collectionChunk runs one download pass and one ingest pass over chunk, all
// from the same archive. A non-nil error stops the whole collection; per-URL
// failures are recorded on their rows and counted. Targets whose segment did not
// download are returned for a later retry pass; on lastRound they are instead
// recorded as failed and nothing is returned.
func (c *worker) collectionChunk(run *collectionRun, lg pipeline.Logger, crawl, seedHost string,
	resolver *pipeline.TopicResolver, chunk []collectionTarget, lastRound bool, seedErr *error) ([]collectionTarget, error) {

	ctx := run.ctx
	outDir := c.cfg.WARCDir(crawl, seedHost)

	segs := make([]pipeline.Segment, len(chunk))
	for i, t := range chunk {
		segs[i] = t.seg
	}

	// One download attempt. A page that hit an HTTP error such as a 503 is not
	// lost: DownloadBatch puts the failed range in a cooldown, and the caller
	// retries the deferred targets after the archive's other chunks are done.
	run.logf(pipeline.LevelInfo, "archive %s: downloading %d segment(s)", crawl, len(segs))
	err := run.retryRateLimit("download", func() error {
		_, _, e := pipeline.DownloadBatch(ctx, c.cfg, lg, outDir, segs, nil)
		return e
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, pipeline.ErrDiskFull) || errors.Is(err, pipeline.ErrRateLimited) {
			return nil, fmt.Errorf("downloading from %s: %w", crawl, err)
		}
		// Other download errors leave some segments missing; they are found
		// by checking the files below.
		run.logf(pipeline.LevelWarn, "download from %s finished with errors: %v", crawl, err)
	}

	// Which files actually arrived.
	byPath := make(map[string]collectionTarget, len(chunk))
	var files []string
	var deferred []collectionTarget
	for _, t := range chunk {
		path, perr := pipeline.SegmentPath(outDir, t.seg)
		if perr != nil || !pipeline.SegmentComplete(path, t.seg) {
			if !lastRound {
				deferred = append(deferred, t)
				continue
			}
			run.stats.FetchedFailed++
			run.markRow(t, jobstore.URLFetchFailed, "segment was not downloaded")
			if t.isSeed {
				*seedErr = errors.New("the seed segment was not downloaded")
			}
			continue
		}
		run.stats.FetchedOK++
		byPath[path] = t
		files = append(files, path)
	}
	// IngestToSolr with no explicit files would index the whole directory, so
	// never call it empty.
	if len(files) == 0 {
		return deferred, nil
	}

	// A file with no outcome yet when ingest returns is failed with the error.
	finished := make(map[string]bool, len(files))
	opts := pipeline.IngestOptions{
		Topic:         run.col.Topic,
		Resolver:      resolver,
		Subcollection: crawl,
		ExplicitFiles: files,
		OnFile: func(path string, outcome pipeline.IngestFileOutcome, ferr error) {
			t, ok := byPath[path]
			if !ok {
				return
			}
			finished[path] = true
			switch outcome {
			case pipeline.IngestFileIndexed:
				run.stats.DocsIndexed++
				run.markRow(t, jobstore.URLIndexed, "")
			case pipeline.IngestFileSkippedType:
				run.stats.DocsFailed++
				run.markRow(t, jobstore.URLIndexFailed, "not an indexable HTML page")
				if t.isSeed {
					*seedErr = errors.New("the seed is not an indexable HTML page")
				}
			default:
				run.stats.DocsFailed++
				detail := "indexing failed"
				if ferr != nil {
					detail = ferr.Error()
				}
				run.markRow(t, jobstore.URLIndexFailed, detail)
				if t.isSeed {
					*seedErr = errors.New(detail)
				}
			}
		},
	}

	run.logf(pipeline.LevelInfo, "archive %s: indexing %d page(s)", crawl, len(files))
	if _, ingErr := pipeline.IngestToSolr(ctx, c.cfg, lg, crawl, seedHost, opts, nil); ingErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		run.logf(pipeline.LevelWarn, "indexing from %s stopped: %v", crawl, ingErr)
		for path, t := range byPath {
			if finished[path] {
				continue
			}
			run.stats.DocsFailed++
			run.markRow(t, jobstore.URLIndexFailed, ingErr.Error())
			if t.isSeed {
				*seedErr = ingErr
			}
		}
	}
	return deferred, nil
}
