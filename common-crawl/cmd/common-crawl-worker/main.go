// main.go — common-crawl-worker  (SHOULD HAVE BEEN NAMED crawl-worker — rename is pending).
//
// ============================================================================
// THIS BINARY HANDLES: Common Crawl probe, domain download, single-URL and
//                      collection jobs. It downloads WARC data; it does not index it.
// ============================================================================
//
// A long-running worker that executes Common Crawl import jobs queued by the
// Admin interface. It runs as `crawler` under systemd, separately from the web
// application, so it can be moved to another machine without touching the
// Admin deployment: it needs MySQL outbound and one inbound port, nothing more.
//
// The job queue in MySQL is the only contract with Admin. The HTTP control API
// in api.go is an advisory fast-path — if Admin cannot reach it, every job still
// runs, just at the next poll instead of immediately. Nothing about correctness
// depends on the API being reachable.
//
// Environment (read from the process environment, or an --env-file):
//
//	DB_HOST DB_PORT DB_USER DB_PASSWORD DB_NAME   database connection
//	COMMON_CRAWL_WORKER_ID          stable instance name, e.g. worker-1
//	COMMON_CRAWL_API_ADDR           listen address for the control API (default :8710)
//	COMMON_CRAWL_API_URL            how Admin should reach this worker; published to the
//	                      worker registry. Default http://<hostname>:<port>
//	COMMON_CRAWL_USER_AGENT         REQUIRED. Sent on every Common Crawl request; include a contact address
//	COMMON_CRAWL_API_SECRET         shared secret required on every control API call
//	COMMON_CRAWL_POLL_SECONDS       fallback DB poll interval (default 60)
//	COMMON_CRAWL_HEARTBEAT_SECONDS  idle heartbeat interval (default 60)
//	COMMON_CRAWL_URL_DUMP_DIR       CDX listing root (default /var/warc/indexes)
//	COMMON_CRAWL_WARC_DIR           WARC root dir; segments live at $dir/segments (default /var/warc)
//	COMMON_CRAWL_INDEX              cluster.idx cache root (default /var/warc/indexes)
//
// The database user should be one dedicated to the worker rather than the
// web application's. Machine traffic is then separately attributable in
// performance_schema and the slow log, and background polling cannot skew the
// query metrics for real users.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
	"gosearchtools/config"
	"gosearchtools/datastore"
	mysqlstore "gosearchtools/datastore/mysql"
)

// version is bumped by hand, the same way appVersion in the web application is.
const version = "v1.00.0068"

// defaultUserAgentPlaceholder is the COMMON_CRAWL_USER_AGENT value shipped in
// .env.example. The worker refuses to start while it is unchanged.
const defaultUserAgentPlaceholder = "YourSearchBot/1.0 (+https://example.com/bot; crawler@example.com)"

// Defaults. The poll interval is deliberately long: the control API is the
// normal way work starts, and this is only the backstop for a missed call.
const (
	defaultAPIAddr          = ":8710"
	defaultPollSeconds      = 60
	defaultHeartbeatSeconds = 60

	// staleWorkerAfter is how long a worker's heartbeat may be silent before
	// its running jobs are requeued. Three missed heartbeats.
	staleWorkerAfter = 5 * time.Minute

	defaultJobPacingSeconds = 10

	// jobPacingCap is the ceiling the inter-job pause backs off to. Doubling
	// from the 10s default (10, 20, 40, ... 2560, 5120) — 5120s (~85min) is
	// the first step past one hour, so this is that step.
	jobPacingCap = 5120 * time.Second
)

// worker holds everything the runner and the API both need.
//
// This process runs independent claim loops for common_crawl_job (domain
// download), probe, import_url and cdx_verify jobs, plus the collection queue.
type worker struct {
	store      *jobstore.Store
	cfg        pipeline.Config
	db         *sql.DB
	logger     *log.Logger

	workerID string
	apiAddr  string
	apiURL   string
	secret   string

	pollInterval      time.Duration
	heartbeatInterval time.Duration

	// jobPacingBase is the floor of the pause drainQueue takes between
	// common_crawl_job runs (COMMON_CRAWL_JOB_PACING_SECONDS, default 10s).
	// jobPacingDelay is the pause actually used for the next job: it doubles
	// (capped at jobPacingCap) whenever a job fails with pipeline.ErrRateLimited,
	// and halves back toward the base after each job that doesn't. Touched only
	// from runClaimLoop's single goroutine, so it needs no lock.
	jobPacingBase  time.Duration
	jobPacingDelay time.Duration

	// wake carries advisory kicks from the control API to the claim loop. It is
	// buffered and non-blocking: several kicks arriving at once collapse into
	// one pass, and a kick while busy is simply dropped because the loop will
	// look again as soon as it is free.
	wake chan struct{}

	// probeWake kicks the dedicated probe claim loop independently of the main loop.
	probeWake chan struct{}

	// importURLWake kicks the dedicated import_url claim loop.
	importURLWake chan struct{}

	// cdxVerifyWake kicks the dedicated cdx_verify claim loop.
	cdxVerifyWake chan struct{}

	// mu guards the fields below, which the API reads while the runner writes.
	mu           sync.Mutex
	state        string
	currentJob   uint64
	currentStage string
	startedAt    time.Time
	lastDBWrite  time.Time
	draining     bool

	// cancelCurrent stops the running common_crawl_job. Replaced on each claim.
	cancelCurrent context.CancelFunc

	// probeCancelCurrent stops a running probe job from the dedicated probe
	// loop. Tracked separately so cancellation is scoped to the probe loop
	// and does not interfere with the main import loop.
	probeCurrentJob    uint64
	probeCancelCurrent context.CancelFunc

	// importURLCancelCurrent stops a running import_url job from its own loop.
	importURLCurrentJob    uint64
	importURLCancelCurrent context.CancelFunc

	// cdxVerifyCancelCurrent stops a running cdx_verify job from its own loop.
	cdxVerifyCurrentJob    uint64
	cdxVerifyCancelCurrent context.CancelFunc

	// collectionWake kicks the dedicated collection claim loop, and
	// collectionCancelCurrent stops a running collection from its own loop.
	collectionWake          chan struct{}
	collectionCurrentJob    uint64
	collectionCancelCurrent context.CancelFunc

	// collectionPacingDelay is the pause before the next collection, the
	// collection loop's own copy of jobPacingDelay. Touched only from
	// drainCollectionQueue's goroutine, so it needs no lock.
	collectionPacingDelay time.Duration

	// configMu guards capabilities and enabled, which are reloaded at runtime.
	configMu     sync.RWMutex
	capabilities []string // nil = all non-probe types; non-nil = only these types
	enabled      bool     // false = stop claiming new jobs
	cpuMaxPct    int      // 0 = no CPU gate; else stop claiming at/above this overall CPU %

	// diskFull and diskStatus are updated every minute by runDiskCheck.
	// Guarded by mu. diskFull blocks new jobs from being claimed.
	diskFull   bool
	diskStatus string

	// cpuStatus is updated every 5s by runCPUCheck. Per-core (or grouped)
	// integer percentages; nil until the first sample completes.
	// Guarded by mu.
	cpuStatus []int

	// cpuOverall is the machine-wide CPU % over the last 5s; cpuGated is true
	// while it is at/above cpuMaxPct (resumes 10 points lower). While gated only
	// urgent jobs are claimed. Guarded by mu.
	cpuOverall int
	cpuGated   bool

	// loadAvg (1-minute) and memUsedMB/memTotalMB are updated with cpuStatus.
	// Zero until the first sample completes. Guarded by mu.
	loadAvg    float64
	memUsedMB  uint64
	memTotalMB uint64

	// downloadBatchSize is how many segments are downloaded per pass.
	// Set via COMMON_CRAWL_DOWNLOAD_BATCH_SIZE (default 25).
	downloadBatchSize int
}

func main() {
	envFile := flag.String("env-file", "", "path to a file of KEY=VALUE environment settings")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("common-crawl-worker", version)
		return
	}

	if *envFile != "" {
		if pid, err := duplicateInstancePID(*envFile); err == nil && pid != 0 {
			fmt.Fprintf(os.Stderr, "error: another instance is already running with --env-file %s (pid %d)\n", *envFile, pid)
			os.Exit(1)
		}
	}

	config.LoadEnv(*envFile)

	logPath := envOr("COMMON_CRAWL_LOG_FILE", "/var/log/gosearch/common-crawl-worker.log")
	var out io.Writer = os.Stdout
	// Try the configured path first, then ~/logs, so there is always a file log
	// even when /var/log/gosearch is not writable by this user.
	logCandidates := []string{logPath}
	if home, herr := os.UserHomeDir(); herr == nil {
		logCandidates = append(logCandidates, filepath.Join(home, "logs", "common-crawl-worker.log"))
	}
	for _, p := range logCandidates {
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			fmt.Fprintf(os.Stderr, "warning: could not create log dir for %s: %v\n", p, err)
			continue
		}
		logFile, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: could not open log file %s: %v\n", p, err)
			continue
		}
		out = io.MultiWriter(logFile, os.Stdout)
		fmt.Fprintf(os.Stderr, "logging to %s\n", p)
		break
	}
	logger := log.New(out, "", log.LstdFlags)

	c, err := newWorker(logger)
	if err != nil {
		logger.Fatalf("startup: %v", err)
	}
	defer c.db.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	info := jobstore.WorkerInfo{
		WorkerID:     c.workerID,
		Hostname:     hostname(),
		PID:          os.Getpid(),
		Version:      version,
		APIURL:       c.apiURL,
		PollInterval: int(c.pollInterval / time.Second),
	}
	if err := c.store.Register(ctx, info); err != nil {
		logger.Fatalf("could not register in the worker table: %v", err)
	}
	logger.Printf("registered as %s (%s), API on %s", c.workerID, version, c.apiURL)
	c.applyMemoryLimit()

	apiSrv := c.startAPI()

	// Fetch the Common Crawl archive list (collinfo.json) now, so the web UI's
	// archive dropdown is filled before the first job runs. A fresh cached copy
	// is reused without a network call; a failure here is only logged, and the
	// list is fetched again the first time a job needs it.
	go func() {
		ids, err := pipeline.CrawlIDs(ctx, c.cfg, nil)
		if err != nil {
			logger.Printf("startup: could not load the Common Crawl archive list: %v", err)
			return
		}
		logger.Printf("startup: Common Crawl archive list has %d archive(s)", len(ids))
	}()

	var wg sync.WaitGroup
	wg.Add(9)
	go func() { defer wg.Done(); c.runClaimLoop(ctx) }()
	go func() { defer wg.Done(); c.runCDXVerifyClaimLoop(ctx) }()
	go func() { defer wg.Done(); c.runCollectionClaimLoop(ctx) }()
	go func() { defer wg.Done(); c.runImportURLClaimLoop(ctx) }()
	go func() { defer wg.Done(); c.runProbeClaimLoop(ctx) }()
	go func() { defer wg.Done(); c.runHeartbeat(ctx) }()
	go func() { defer wg.Done(); c.runDiskCheck(ctx) }()
	go func() { defer wg.Done(); c.runCPUCheck(ctx) }()
	go func() { defer wg.Done(); c.runMemoryLog(ctx) }()

	<-ctx.Done()
	logger.Printf("shutdown requested, finishing current work")

	// Give the API a moment to stop accepting, then let the runner unwind.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = apiSrv.Shutdown(shutdownCtx)

	wg.Wait()

	// A clean stop is recorded so the dashboard can tell it from a crash.
	if err := c.store.Shutdown(context.Background(), c.workerID); err != nil {
		logger.Printf("could not record clean shutdown: %v", err)
	}
	logger.Printf("stopped")
}

func newWorker(logger *log.Logger) (*worker, error) {
	dbCfg := datastore.MySQLFromEnv()
	if dbCfg.Host == "" || dbCfg.Name == "" {
		return nil, fmt.Errorf("DB_HOST and DB_NAME must be set (use --env-file to load them)")
	}

	openCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db, err := mysqlstore.Open(openCtx, dbCfg)
	if err != nil {
		return nil, err
	}

	workerID := envOr("COMMON_CRAWL_WORKER_ID", "")
	if workerID == "" {
		// A per-host default is better than refusing to start, but it is not a
		// substitute for naming instances when there are several on one box.
		workerID = hostname() + "-worker"
	}

	apiAddr := envOr("COMMON_CRAWL_API_ADDR", defaultAPIAddr)
	apiURL := envOr("COMMON_CRAWL_API_URL", "")
	if apiURL == "" {
		apiURL = "http://" + hostname() + portOf(apiAddr)
	}

	pipeCfg, err := pipelineConfigFromEnv()
	if err != nil {
		db.Close()
		return nil, err
	}

	jobPacingBase := time.Duration(envInt("COMMON_CRAWL_JOB_PACING_SECONDS", defaultJobPacingSeconds)) * time.Second
	// In-memory cache of parsed cluster.idx files. 0 turns it off.
	blockIndexMB := pipeline.DefaultBlockIndexCacheMB
	if v := strings.TrimSpace(os.Getenv("COMMON_CRAWL_BLOCK_INDEX_CACHE_MB")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			blockIndexMB = n
		}
	}
	pipeline.SetBlockIndexCacheLimitMB(blockIndexMB)
	logger.Printf("block index cache limit: %d MB", blockIndexMB)

	downloadBatchSize := envInt("COMMON_CRAWL_DOWNLOAD_BATCH_SIZE", 25)
	if downloadBatchSize < 1 {
		downloadBatchSize = 25
	}

	c := &worker{
		store:             jobstore.New(db),
		cfg:               pipeCfg,
		db:                db,
		logger:            logger,
		workerID:          workerID,
		apiURL:            apiURL,
		secret:            os.Getenv("COMMON_CRAWL_API_SECRET"),
		pollInterval:      time.Duration(envInt("COMMON_CRAWL_POLL_SECONDS", defaultPollSeconds)) * time.Second,
		heartbeatInterval: time.Duration(envInt("COMMON_CRAWL_HEARTBEAT_SECONDS", defaultHeartbeatSeconds)) * time.Second,
		jobPacingBase:     jobPacingBase,
		jobPacingDelay:    jobPacingBase,

		collectionPacingDelay: jobPacingBase,
		downloadBatchSize: downloadBatchSize,
		wake:              make(chan struct{}, 1),
		probeWake:         make(chan struct{}, 1),
		importURLWake:     make(chan struct{}, 1),
		cdxVerifyWake:     make(chan struct{}, 1),
		collectionWake:    make(chan struct{}, 1),
		state:             jobstore.WorkerStarting,
		startedAt:         time.Now(),
		enabled:           true,
	}
	c.apiAddr = apiAddr

	// Load per-worker config from common_crawl_worker_config. If a row exists,
	// its api_secret overrides the env var and its capabilities restrict what
	// jobs this worker will claim.
	startCtx, startCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer startCancel()
	if cfg, err := c.store.LoadWorkerConfig(startCtx, workerID); err != nil {
		logger.Printf("WARNING: could not load worker config from DB: %v", err)
	} else if cfg != nil {
		c.capabilities = cfg.Capabilities
		c.enabled = cfg.Enabled
		c.cpuMaxPct = cfg.CPUMaxPct
		if cfg.APISecret != "" {
			c.secret = cfg.APISecret
		}
		if !cfg.Enabled {
			logger.Printf("WARNING: this worker is marked disabled in common_crawl_worker_config — it will not claim jobs")
		}
		if len(cfg.Capabilities) > 0 {
			logger.Printf("capabilities restricted to: %s", strings.Join(cfg.Capabilities, ", "))
		}
	}

	if c.secret == "" {
		logger.Printf("WARNING: COMMON_CRAWL_API_SECRET is not set — the control API is unauthenticated. " +
			"Bind it to a private interface or set the secret.")
	}
	return c, nil
}

func pipelineConfigFromEnv() (pipeline.Config, error) {
	cfg, err := pipeline.DefaultConfig()
	if err != nil {
		// Only fatal if the caller also gave us no explicit directory.
		if os.Getenv("COMMON_CRAWL_URL_DUMP_DIR") == "" {
			return pipeline.Config{}, fmt.Errorf(
				"could not determine a home directory for the CDX listing root; set COMMON_CRAWL_URL_DUMP_DIR: %w", err)
		}
		cfg = pipeline.Config{}
	}

	if v := os.Getenv("COMMON_CRAWL_URL_DUMP_DIR"); v != "" {
		cfg.URLDumpBaseDir = v
	}
	if v := os.Getenv("COMMON_CRAWL_WARC_DIR"); v != "" {
		cfg.WARCBaseDir = filepath.Join(v, "segments")
	}
	if v := os.Getenv("COMMON_CRAWL_INDEX"); v != "" {
		cfg.ClusterIdxBaseDir = v
	}
	if cfg.WARCBaseDir == "" {
		cfg.WARCBaseDir = "/var/warc/segments"
	}
	cfg.UserAgent = strings.TrimSpace(os.Getenv("COMMON_CRAWL_USER_AGENT"))
	if cfg.UserAgent == "" {
		return cfg, fmt.Errorf("COMMON_CRAWL_USER_AGENT must be set: Common Crawl asks every client to identify itself with a contact address, e.g. YourSearchBot/1.0 (+https://example.com/bot; crawler@example.com)")
	}
	if cfg.UserAgent == defaultUserAgentPlaceholder {
		return cfg, fmt.Errorf("COMMON_CRAWL_USER_AGENT is still the example value from .env.example: replace it with your own bot name, site and contact address")
	}
	if cfg.URLDumpBaseDir == "" {
		return cfg, fmt.Errorf("no CDX listing root: set COMMON_CRAWL_URL_DUMP_DIR")
	}
	cfg.DownloadConcurrency = envInt("COMMON_CRAWL_DOWNLOAD_CONCURRENCY", 1)
	cfg.RangeCoalesceGapMB = envInt("COMMON_CRAWL_COALESCE_GAP_MB", 50)
	cfg.RequestIntervalMS = envInt("COMMON_CRAWL_REQUEST_INTERVAL_MS", 200)
	return cfg, nil
}

// reloadConfig re-reads this worker's row from common_crawl_worker_config and
// updates capabilities and enabled in memory. Called on the poll tick and from
// the /config/reload control API endpoint.
func (c *worker) reloadConfig(ctx context.Context) error {
	cfg, err := c.store.LoadWorkerConfig(ctx, c.workerID)
	if err != nil {
		return err
	}
	c.configMu.Lock()
	if cfg == nil {
		c.capabilities = nil
		c.enabled = true
		c.cpuMaxPct = 0
	} else {
		c.capabilities = cfg.Capabilities
		c.enabled = cfg.Enabled
		c.cpuMaxPct = cfg.CPUMaxPct
		if cfg.APISecret != "" {
			c.secret = cfg.APISecret
		}
	}
	c.configMu.Unlock()
	return nil
}

// importAcceptedTypes returns the job types the import loop should claim.
// Returns nil when capabilities is unrestricted (claim all non-probe types).
// Returns a non-nil slice (possibly empty) when capabilities are set.
func (c *worker) importAcceptedTypes() []string {
	c.configMu.RLock()
	caps := c.capabilities
	c.configMu.RUnlock()
	if caps == nil {
		return nil
	}
	capSet := make(map[string]bool, len(caps))
	for _, t := range caps {
		capSet[t] = true
	}
	out := []string{}
	for _, t := range []string{jobstore.TypeImport} {
		if capSet[t] {
			out = append(out, t)
		}
	}
	return out
}

// canRunProbe reports whether this worker should claim probe jobs.
func (c *worker) canRunProbe() bool {
	c.configMu.RLock()
	caps := c.capabilities
	c.configMu.RUnlock()
	if caps == nil {
		return true
	}
	for _, t := range caps {
		if t == jobstore.TypeProbe {
			return true
		}
	}
	return false
}

// isCPUGated reports whether the CPU gate is closed (only urgent jobs may be claimed).
func (c *worker) isCPUGated() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cpuGated
}

// updateCPUGate records the overall CPU % and applies the hysteresis: close the
// gate at/above cpuMaxPct, reopen once it falls 10 points below. cpuMaxPct 0 = off.
func (c *worker) updateCPUGate(overall int) {
	c.configMu.RLock()
	max := c.cpuMaxPct
	c.configMu.RUnlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cpuOverall = overall
	switch {
	case max <= 0:
		c.cpuGated = false
	case overall >= max:
		c.cpuGated = true
	case overall < max-10:
		c.cpuGated = false
	}
}

// isEnabled reports whether this worker is allowed to claim new jobs.
func (c *worker) isEnabled() bool {
	c.configMu.RLock()
	defer c.configMu.RUnlock()
	return c.enabled
}

// runClaimLoop is the worker's main loop. It waits for a kick or the poll
// timer, then drains the queue until it is empty.
func (c *worker) runClaimLoop(ctx context.Context) {
	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()

	// One pass immediately at startup: a job queued while this worker was down
	// should not wait for the first tick.
	c.drainQueue(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.wake:
			c.drainQueue(ctx)
		case <-ticker.C:
			// Re-read capabilities/enabled from the config table on each tick so
			// Admin changes take effect without a restart.
			if err := c.reloadConfig(ctx); err != nil {
				c.logger.Printf("config reload failed: %v", err)
			}
			// The poll is also when abandoned work gets picked back up.
			if n, err := c.store.ReclaimAbandoned(ctx, staleWorkerAfter); err != nil {
				c.logger.Printf("reclaim check failed: %v", err)
			} else if n > 0 {
				c.logger.Printf("requeued %d job(s) from workers that stopped reporting", n)
			}
			c.drainQueue(ctx)
		}
	}
}

// drainQueue claims and runs jobs until the queue is empty or we are told to
// stop.
func (c *worker) drainQueue(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if c.isDraining() {
			return
		}
		if !c.isEnabled() {
			return
		}
		c.mu.Lock()
		diskFull := c.diskFull
		c.mu.Unlock()
		if diskFull {
			c.logger.Printf("disk full — skipping claim until space is available")
			return
		}

		accepted := c.importAcceptedTypes()
		job, err := c.store.ClaimNext(ctx, c.workerID, accepted, c.isCPUGated())
		if err != nil {
			c.logger.Printf("claim failed: %v", err)
			_ = c.store.SetWorkerError(ctx, c.workerID, err.Error())
			return
		}
		if job == nil {
			c.setIdle(ctx)
			return
		}

		jobErr := c.runJob(ctx, job)
		c.applyJobPacing(jobErr)
		if !c.sleepPacing(ctx) {
			return
		}
	}
}

// applyJobPacing adjusts jobPacingDelay for the next job based on how the one
// that just ran finished: a Common-Crawl rate-limit doubles it (capped at
// jobPacingCap), anything else decays it back toward jobPacingBase.
func (c *worker) applyJobPacing(jobErr error) {
	if errors.Is(jobErr, pipeline.ErrRateLimited) {
		if c.jobPacingDelay < c.jobPacingBase {
			c.jobPacingDelay = c.jobPacingBase
		} else {
			c.jobPacingDelay *= 2
			if c.jobPacingDelay > jobPacingCap {
				c.jobPacingDelay = jobPacingCap
			}
		}
		c.logger.Printf("rate limited by Common Crawl; pausing %s before the next job", c.jobPacingDelay)
		return
	}
	if c.jobPacingDelay > c.jobPacingBase {
		c.jobPacingDelay /= 2
		if c.jobPacingDelay < c.jobPacingBase {
			c.jobPacingDelay = c.jobPacingBase
		}
	}
}

// sleepPacing pauses for jobPacingDelay before the next claim, returning
// false if the context was cancelled first.
func (c *worker) sleepPacing(ctx context.Context) bool {
	if c.jobPacingDelay <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(c.jobPacingDelay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// runHeartbeat refreshes liveness on a timer. While a job is running its
// progress writes already prove the worker is alive, so this only writes when
// idle — one row per worker per interval, not one per job.
func (c *worker) runHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(c.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.mu.Lock()
			state, job := c.state, c.currentJob
			c.mu.Unlock()

			if err := c.store.Heartbeat(ctx, c.workerID, state, job); err != nil {
				c.logger.Printf("heartbeat failed: %v", err)
				continue
			}
			c.noteDBWrite()
		}
	}
}

// runDiskCheck polls disk free space every minute and updates diskFull/diskStatus.
// A full disk blocks new jobs from being claimed; existing jobs are not cancelled.
func (c *worker) runDiskCheck(ctx context.Context) {
	check := func() {
		ds, err := pipeline.CheckDisk(c.cfg.WARCBaseDir)
		if err != nil {
			c.logger.Printf("disk check: %v", err)
			return
		}
		c.mu.Lock()
		c.diskFull = ds.Full
		c.diskStatus = ds.Status
		c.mu.Unlock()
		if ds.Full {
			c.logger.Printf("disk full (%s) — not claiming new jobs until space is available", ds.Status)
		}
		if dbErr := c.store.SetDiskStatus(context.Background(), c.workerID, ds.Status); dbErr != nil {
			c.logger.Printf("disk check: persist status: %v", dbErr)
		}
	}
	check()

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check()
		}
	}
}

// kick is the advisory wake-up from the control API. Non-blocking on purpose.
func (c *worker) kick() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// kickProbe wakes the probe-only claim loop.
func (c *worker) kickProbe() {
	select {
	case c.probeWake <- struct{}{}:
	default:
	}
}

func (c *worker) setIdle(ctx context.Context) {
	c.mu.Lock()
	c.state = jobstore.WorkerIdle
	c.currentJob = 0
	c.currentStage = ""
	c.mu.Unlock()
	if err := c.store.Heartbeat(ctx, c.workerID, jobstore.WorkerIdle, 0); err == nil {
		c.noteDBWrite()
	}
}

func (c *worker) isDraining() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.draining
}

func (c *worker) noteDBWrite() {
	c.mu.Lock()
	c.lastDBWrite = time.Now()
	c.mu.Unlock()
}

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

func hostname() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "unknown-host"
	}
	return h
}

// portOf turns a listen address into the ":port" part for building a URL.
func portOf(addr string) string {
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[i:]
	}
	return ":" + addr
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

// duplicateInstancePID scans /proc for another process running this binary
// with the same --env-file argument. Returns the PID if found, 0 otherwise.
// Errors reading /proc are silently ignored — a failed check is not a reason
// to refuse to start.
func duplicateInstancePID(envFile string) (int, error) {
	absEnvFile, err := filepath.Abs(envFile)
	if err != nil {
		absEnvFile = envFile
	}
	self := os.Getpid()
	selfExe := filepath.Base(os.Args[0])

	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil {
			continue
		}
		// cmdline fields are NUL-separated; trailing NUL gives an empty last element.
		args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
		if len(args) == 0 || filepath.Base(args[0]) != selfExe {
			continue
		}
		for i, a := range args {
			var val string
			switch {
			case (a == "--env-file" || a == "-env-file") && i+1 < len(args):
				val = args[i+1]
			case strings.HasPrefix(a, "--env-file="):
				val = strings.TrimPrefix(a, "--env-file=")
			case strings.HasPrefix(a, "-env-file="):
				val = strings.TrimPrefix(a, "-env-file=")
			default:
				continue
			}
			absVal, err := filepath.Abs(val)
			if err != nil {
				absVal = val
			}
			if absVal == absEnvFile {
				return pid, nil
			}
		}
	}
	return 0, nil
}
