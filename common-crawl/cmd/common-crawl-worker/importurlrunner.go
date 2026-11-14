// importurlrunner.go - dedicated claim loop for import_url (single URL) jobs.
//
// One URL is one CDX lookup, one segment download and one ingest, so it should
// not wait behind a multi-hour domain import in runClaimLoop. Mirrors
// retopicrunner.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

// runImportURLClaimLoop claims only import_url jobs, independent of the import loop.
func (c *worker) runImportURLClaimLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	c.drainImportURLQueue(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.importURLWake:
			c.drainImportURLQueue(ctx)
		case <-ticker.C:
			c.drainImportURLQueue(ctx)
		}
	}
}

func (c *worker) drainImportURLQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if c.isDraining() || !c.isEnabled() || !c.canRunImportURL() {
			return
		}
		c.mu.Lock()
		diskFull := c.diskFull
		c.mu.Unlock()
		if diskFull {
			return
		}

		job, err := c.store.ClaimNextOfType(ctx, c.workerID, jobstore.TypeImportURL, c.isCPUGated())
		if err != nil {
			c.logger.Printf("import_url claim failed: %v", err)
			return
		}
		if job == nil {
			return
		}

		c.runImportURLJobTracked(ctx, job)
	}
}

// runImportURLJobTracked wraps runImportURLJob with its own cancel/tracking so
// cancellation is independent from the import loop's.
func (c *worker) runImportURLJobTracked(ctx context.Context, job *jobstore.Job) {
	jobCtx, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	c.importURLCurrentJob = job.ID
	c.importURLCancelCurrent = cancel
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.importURLCurrentJob = 0
		c.importURLCancelCurrent = nil
		c.mu.Unlock()
	}()

	c.logger.Printf("import_url loop job %d: %s", job.ID, job.URL)
	lg := c.jobLogger(jobCtx, job.ID)
	lg.Log(pipeline.LevelInfo, "", fmt.Sprintf("starting %s for %s on %s", job.JobType, job.Domain, c.workerID))

	summary, err := c.runImportURLJob(jobCtx, job, lg)

	if errors.Is(err, context.Canceled) || jobCtx.Err() != nil {
		lg.Log(pipeline.LevelWarn, "", "import_url job cancelled")
		if merr := c.store.MarkCancelled(context.Background(), job.ID); merr != nil {
			c.logger.Printf("import_url job %d: could not mark cancelled: %v", job.ID, merr)
		}
		return
	}

	if err != nil {
		lg.Log(pipeline.LevelError, "", err.Error())
		if ferr := c.store.Fail(context.Background(), job.ID, firstLine(err.Error())); ferr != nil {
			c.logger.Printf("import_url job %d: could not mark failed: %v", job.ID, ferr)
		}
		c.logger.Printf("import_url job %d: failed: %v", job.ID, err)
		return
	}

	finishedMsg := "finished on " + c.workerID
	if summary != "" {
		finishedMsg += ". " + summary
	}
	lg.Log(pipeline.LevelInfo, "", finishedMsg)
	if ferr := c.store.Finish(context.Background(), job.ID); ferr != nil {
		c.logger.Printf("import_url job %d: could not mark done: %v", job.ID, ferr)
	}
	c.logger.Printf("import_url job %d: done", job.ID)
}

// kickImportURL wakes the import_url-only claim loop.
func (c *worker) kickImportURL() {
	select {
	case c.importURLWake <- struct{}{}:
	default:
	}
}

// canRunImportURL reports whether this worker should claim import_url jobs.
func (c *worker) canRunImportURL() bool {
	c.configMu.RLock()
	caps := c.capabilities
	c.configMu.RUnlock()
	if caps == nil {
		return true
	}
	for _, t := range caps {
		if t == jobstore.TypeImportURL {
			return true
		}
	}
	return false
}
