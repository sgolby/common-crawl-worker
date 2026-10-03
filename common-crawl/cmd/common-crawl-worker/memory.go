// memory.go - the worker's soft memory limit and its memory log line.
//
// Go's garbage collector lets the heap grow to roughly twice the live data
// before it collects, and it hands freed memory back to the operating system
// lazily. With the block index cache holding up to 1.5GB of live data, the
// process can sit well above that. Two settings in the worker's .env keep it
// in check:
//
//	COMMON_CRAWL_MEMORY_LIMIT_MB   soft limit for the whole Go heap. Near it the
//	                               collector works harder and returns memory; it
//	                               never kills the process. Default 3072, 0 off.
//	COMMON_CRAWL_MEMORY_LOG_SECONDS  how often the memory line is logged.
//	                               Default 60, 0 off.
//
// GOMEMLIMIT is not used, because the Go runtime reads it before the worker has
// loaded its .env file.
package main

import (
	"context"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"gosearchtools/common-crawl/pipeline"
)

const (
	defaultMemoryLimitMB   = 3072
	defaultMemoryLogSecond = 60
)

// envIntAllowZero is envInt, except that an explicit 0 is a valid value.
func envIntAllowZero(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return fallback
	}
	return n
}

// applyMemoryLimit sets the soft memory limit from the environment.
func (c *worker) applyMemoryLimit() {
	mb := envIntAllowZero("COMMON_CRAWL_MEMORY_LIMIT_MB", defaultMemoryLimitMB)
	if mb == 0 {
		c.logger.Printf("memory limit: off")
		return
	}
	debug.SetMemoryLimit(int64(mb) << 20)
	c.logger.Printf("memory limit: %d MB (soft)", mb)
}

// runMemoryLog logs one line of Go memory statistics and block index cache
// statistics every interval, so a high resident size can be told apart as live
// data, collector headroom, or memory not yet returned to the system.
func (c *worker) runMemoryLog(ctx context.Context) {
	secs := envIntAllowZero("COMMON_CRAWL_MEMORY_LOG_SECONDS", defaultMemoryLogSecond)
	if secs == 0 {
		return
	}
	ticker := time.NewTicker(time.Duration(secs) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.logMemory()
		}
	}
}

func (c *worker) logMemory() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	archives, cacheBytes, hits, misses, evicted := pipeline.BlockIndexCacheStats()

	const mb = 1 << 20
	c.logger.Printf("memory: heap in use %d MB, heap idle %d MB (of which returned to the OS %d MB), "+
		"heap objects %d MB, total from OS %d MB, GC cycles %d | block index cache: %d archive(s), %d MB, %d hit(s), %d miss(es), %d eviction(s)",
		m.HeapInuse/mb, m.HeapIdle/mb, m.HeapReleased/mb,
		m.HeapAlloc/mb, m.Sys/mb, m.NumGC,
		archives, cacheBytes/mb, hits, misses, evicted)
}
