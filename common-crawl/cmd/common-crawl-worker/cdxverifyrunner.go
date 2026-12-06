// cdxverifyrunner.go - dedicated claim loop for cdx_verify jobs.
//
// cdx_verify reads the CDX index and writes probe_cache, like probe, but is
// heavier, so it must not hold up the probe loop. Mirrors importurlrunner.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

// runCDXVerifyClaimLoop claims only cdx_verify jobs, independent of the probe
// and import loops.
func (c *worker) runCDXVerifyClaimLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	c.drainCDXVerifyQueue(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.cdxVerifyWake:
			c.drainCDXVerifyQueue(ctx)
		case <-ticker.C:
			c.drainCDXVerifyQueue(ctx)
		}
	}
}

func (c *worker) drainCDXVerifyQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if !c.isEnabled() || !c.canRunCDXVerify() {
			return
		}

		job, err := c.store.ClaimNextOfType(ctx, c.workerID, jobstore.TypeCDXVerify, c.isCPUGated())
		if err != nil {
			c.logger.Printf("cdx_verify claim failed: %v", err)
			return
		}
		if job == nil {
			return
		}

		c.runCDXVerifyJobTracked(ctx, job)
	}
}

// runCDXVerifyJobTracked wraps runCDXVerifyJob with its own cancel/tracking so
// cancellation is independent from the other loops.
func (c *worker) runCDXVerifyJobTracked(ctx context.Context, job *jobstore.Job) {
	jobCtx, cancel := context.WithCancel(ctx)

	c.mu.Lock()
	c.cdxVerifyCurrentJob = job.ID
	c.cdxVerifyCancelCurrent = cancel
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.cdxVerifyCurrentJob = 0
		c.cdxVerifyCancelCurrent = nil
		c.mu.Unlock()
	}()

	c.logger.Printf("cdx_verify loop job %d: %s", job.ID, job.Domain)
	lg := c.jobLogger(jobCtx, job.ID)
	lg.Log(pipeline.LevelInfo, "", fmt.Sprintf("starting %s for %s on %s", jobTypeLabel(job.JobType), job.Domain, c.workerID))

	summary, err := c.runCDXVerifyJob(jobCtx, job, lg)

	if errors.Is(err, context.Canceled) || jobCtx.Err() != nil {
		lg.Log(pipeline.LevelWarn, "", "CDX total job cancelled")
		if merr := c.store.MarkCancelled(context.Background(), job.ID); merr != nil {
			c.logger.Printf("cdx_verify job %d: could not mark cancelled: %v", job.ID, merr)
		}
		return
	}

	if err != nil {
		lg.Log(pipeline.LevelError, "", err.Error())
		if ferr := c.store.Fail(context.Background(), job.ID, firstLine(err.Error())); ferr != nil {
			c.logger.Printf("cdx_verify job %d: could not mark failed: %v", job.ID, ferr)
		}
		c.logger.Printf("cdx_verify job %d: failed: %v", job.ID, err)
		return
	}

	finishedMsg := "finished on " + c.workerID
	if summary != "" {
		finishedMsg += ". " + summary
	}
	lg.Log(pipeline.LevelInfo, "", finishedMsg)
	if ferr := c.store.Finish(context.Background(), job.ID); ferr != nil {
		c.logger.Printf("cdx_verify job %d: could not mark done: %v", job.ID, ferr)
	}
	c.logger.Printf("cdx_verify job %d: done", job.ID)
}

// kickCDXVerify wakes the cdx_verify-only claim loop.
func (c *worker) kickCDXVerify() {
	select {
	case c.cdxVerifyWake <- struct{}{}:
	default:
	}
}

// canRunCDXVerify reports whether this worker should claim cdx_verify jobs.
func (c *worker) canRunCDXVerify() bool {
	c.configMu.RLock()
	caps := c.capabilities
	c.configMu.RUnlock()
	if caps == nil {
		return true
	}
	for _, t := range caps {
		if t == jobstore.TypeCDXVerify {
			return true
		}
	}
	return false
}
