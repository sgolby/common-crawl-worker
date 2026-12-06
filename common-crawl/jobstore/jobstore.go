// jobstore.go — the worker's view of the job queue.
//
// This is the worker half of common_crawl_job / common_crawl_job_log /
// common_crawl_worker / common_crawl_probe_cache. The Admin half lives in
// web/datastore/mysql/commoncrawl.go: the two processes are in different Go
// modules and do genuinely different things (Admin enqueues and reads, the
// worker claims and writes progress), so they do not share code.
//
// Every query issued from here carries a /* worker */ comment. Combined with
// the worker connecting as its own MySQL user, that keeps machine traffic
// separately attributable in performance_schema and the slow log, so background
// polling cannot skew the query metrics for real users.
package jobstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

// Job states, matching common_crawl_job.state.
const (
	StateQueued     = "queued"
	StateRunning    = "running"
	StateDone       = "done"
	StateFailed     = "failed"
	StateCancelling = "cancelling"
	StateCancelled  = "cancelled"
)

// Job types, matching common_crawl_job.job_type.
const (
	TypeProbe      = "probe"
	TypeImport     = "import"
	TypeImportURL  = "import_url"
	TypeCDXVerify  = "cdx_verify" // probe + CDX listing only; no WARC download
)

// Worker states, matching common_crawl_worker.state.
const (
	WorkerStarting = "starting"
	WorkerIdle     = "idle"
	WorkerBusy     = "busy"
	WorkerDraining = "draining"
	WorkerStopped  = "stopped"
)

// maxErrorText matches common_crawl_job.error_text.
const maxErrorText = 1000

// maxLogMessage matches common_crawl_job_log.message.
const maxLogMessage = 1000

// Job is one row of common_crawl_job.
type Job struct {
	ID          uint64
	JobType     string
	State       string
	Stage       string
	Domain      string
	URL         string // set only for job_type='import_url'
	CrawlID     string
	Topic       string
	MaxSegments int
	Priority    int

	EstPages      int
	EstRecords    int64
	CDXRecords    int64
	SegmentsTotal int
	SegmentsDone  int
	DocsIndexed   int
	DocsFailed    int

	ErrorText   string
	WorkerID    string
	RequestedBy string

	CreateTime time.Time
}

// Store is the worker's database access. It holds no state beyond the
// handle, so it is safe to share across goroutines.
type Store struct {
	db        *sql.DB
	serverLoc *time.Location
}

// New wraps an open, verified *sql.DB and detects the DB server's timezone
// so timestamps written from this worker land in the correct local time.
func New(db *sql.DB) *Store {
	loc := time.UTC
	var tz string
	if err := db.QueryRow("SELECT @@system_time_zone").Scan(&tz); err == nil {
		if l, err := time.LoadLocation(tz); err == nil {
			loc = l
		}
	}
	return &Store{db: db, serverLoc: loc}
}

// DB exposes the underlying handle for callers that need it — the topic
// resolver takes an *sql.DB directly.
func (s *Store) DB() *sql.DB { return s.db }

// ---------------------------------------------------------------------------
// Claiming
// ---------------------------------------------------------------------------

// WorkerConfig is one row of common_crawl_worker_config.
// A nil pointer means no row exists for the worker — default behaviour applies.
type WorkerConfig struct {
	WorkerID     string
	APISecret    string
	Capabilities []string // nil = all types; non-nil = only claim these types
	Enabled      bool
	CPUMaxPct    int // 0 = no CPU gate
}

// LoadWorkerConfig returns the config row for workerID, or nil if none exists.
func (s *Store) LoadWorkerConfig(ctx context.Context, workerID string) (*WorkerConfig, error) {
	var apiSecret, caps sql.NullString
	var enabled bool
	var cpuMax int
	err := s.db.QueryRowContext(ctx, `/* worker */
		SELECT api_secret, capabilities, enabled, cpu_max_pct
		  FROM common_crawl_worker_config
		 WHERE worker_id = ?`, workerID).
		Scan(&apiSecret, &caps, &enabled, &cpuMax)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load worker config: %w", err)
	}
	cfg := &WorkerConfig{
		WorkerID:  workerID,
		APISecret: apiSecret.String,
		Enabled:   enabled,
		CPUMaxPct: cpuMax,
	}
	if caps.String != "*" {
		// Non-nil slice (even empty) means restricted. nil means unrestricted.
		cfg.Capabilities = []string{}
		for _, t := range strings.Split(caps.String, ",") {
			if t = strings.TrimSpace(t); t != "" && t != "none" {
				cfg.Capabilities = append(cfg.Capabilities, t)
			}
		}
	}
	return cfg, nil
}

// probeGraceSeconds is how long a probe waits for its preferred worker before
// any other capable worker may claim it.
const probeGraceSeconds = "15"

// claimTxOptions is used by every claim transaction. The worker's claim loops
// wake together, and under REPEATABLE READ a FOR UPDATE scan keeps a lock on
// every row it reads, even rows its WHERE filters out (the main loop scans
// queued probes and drops them). A concurrent claim then SKIP LOCKs past that
// row and the job waits for a later poll. READ COMMITTED releases the lock on
// non-matching rows at once.
var claimTxOptions = &sql.TxOptions{Isolation: sql.LevelReadCommitted}

// claimEligibility returns the extra WHERE clause, ORDER BY prefix and args that
// implement claim_delay_seconds, preferred_worker_id and urgent. Placeholders
// appear in the order: where args, then order args.
//
// Probe jobs bypass the claim delay. They honour preferred_worker_id for only
// probeGraceSeconds, then any capable worker may take them (redundancy).
//
// urgentOnly (used while the worker's CPU gate is closed) restricts the claim to
// urgent jobs, which bypass every delay and preference.
func claimEligibility(workerID string, urgentOnly bool) (where, order string, whereArgs, orderArgs []any) {
	if urgentOnly {
		return " AND urgent = 1", "urgent DESC,", nil, nil
	}
	const age = "TIMESTAMPDIFF(SECOND, GREATEST(create_time, COALESCE(recollection_time, create_time)), NOW())"
	const delay = "COALESCE((SELECT claim_delay_seconds FROM common_crawl_worker_config WHERE worker_id = ?), 0)"
	// preferred_grace_seconds: extra wait for a worker that is NOT the job's preferred worker.
	const grace = "COALESCE((SELECT preferred_grace_seconds FROM common_crawl_worker_config WHERE worker_id = ?), 600)"
	// A probe skips the claim delay. Its preferred worker takes it at once; any other
	// worker only after probeGraceSeconds, so a down preferred worker never strands it.
	where = ` AND (urgent = 1
	           OR (job_type = 'probe' AND (preferred_worker_id IS NULL OR preferred_worker_id = ?
	                OR ` + age + ` >= ` + probeGraceSeconds + `))
	           OR (` + age + ` >= ` + delay + `
	           AND (preferred_worker_id IS NULL OR preferred_worker_id = ?
	                OR ` + age + ` >= ` + delay + ` + ` + grace + `)))`
	order = "urgent DESC, (preferred_worker_id = ?) DESC,"
	return where, order, []any{workerID, workerID, workerID, workerID, workerID}, []any{workerID}
}

// ClaimNext takes the highest-priority queued job and marks it running.
//
// FOR UPDATE SKIP LOCKED is what makes several workers safe against each
// other: a row another worker is already claiming is stepped over rather than
// waited on. Returns nil with no error when the queue is empty.
//
// acceptedTypes restricts which job_type values are claimed. When nil, all
// non-probe types are eligible (preserving the original behaviour). When
// non-nil and empty, nothing is claimed and nil is returned immediately.
func (s *Store) ClaimNext(ctx context.Context, workerID string, acceptedTypes []string, urgentOnly bool) (*Job, error) {
	if acceptedTypes != nil && len(acceptedTypes) == 0 {
		return nil, nil
	}

	tx, err := s.db.BeginTx(ctx, claimTxOptions)
	if err != nil {
		return nil, fmt.Errorf("claim: begin: %w", err)
	}
	defer tx.Rollback()

	var j Job
	var stage, jobURL, crawlID, topic, requestedBy sql.NullString
	var maxSegments sql.NullInt64

	// /* worker-poll */ marks the query that runs on the idle timer, so it can
	// be excluded from query-performance dashboards by digest.
	// Probe jobs are intentionally excluded here: they are claimed by the
	// dedicated probe loop (ClaimNextOfType) so they never block behind a
	// multi-hour download in this loop.
	var q string
	var qArgs []any
	elWhere, elOrder, elWhereArgs, elOrderArgs := claimEligibility(workerID, urgentOnly)
	// The COALESCE guard allows workers with no config row (enabled IS NULL)
	// to claim freely; only an explicit enabled=0 blocks them.
	if acceptedTypes == nil {
		q = `/* worker-poll */
		SELECT id, job_type, stage, domain, url, crawl_id, topic, max_segments, priority, requested_by
		  FROM common_crawl_job
		 WHERE state = 'queued' AND job_type NOT IN ('probe', 'cdx_verify', 'import_url')
		   AND (recollection_time IS NULL OR recollection_time <= NOW())
		   AND COALESCE((SELECT enabled FROM common_crawl_worker_config WHERE worker_id = ?), 1) != 0` +
			elWhere + `
		 ORDER BY ` + elOrder + ` priority DESC, id
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`
		qArgs = append(qArgs, workerID)
		qArgs = append(qArgs, elWhereArgs...)
		qArgs = append(qArgs, elOrderArgs...)
	} else {
		ph := strings.Repeat("?,", len(acceptedTypes))
		q = `/* worker-poll */
		SELECT id, job_type, stage, domain, url, crawl_id, topic, max_segments, priority, requested_by
		  FROM common_crawl_job
		 WHERE state = 'queued' AND job_type IN (` + ph[:len(ph)-1] + `)
		   AND (recollection_time IS NULL OR recollection_time <= NOW())
		   AND COALESCE((SELECT enabled FROM common_crawl_worker_config WHERE worker_id = ?), 1) != 0` +
			elWhere + `
		 ORDER BY ` + elOrder + ` priority DESC, id
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`
		for _, t := range acceptedTypes {
			qArgs = append(qArgs, t)
		}
		qArgs = append(qArgs, workerID)
		qArgs = append(qArgs, elWhereArgs...)
		qArgs = append(qArgs, elOrderArgs...)
	}

	err = tx.QueryRowContext(ctx, q, qArgs...).
		Scan(&j.ID, &j.JobType, &stage, &j.Domain, &jobURL, &crawlID, &topic, &maxSegments, &j.Priority, &requestedBy)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim: select: %w", err)
	}

	j.Stage = stage.String
	j.URL = jobURL.String
	j.CrawlID = crawlID.String
	j.Topic = topic.String
	j.RequestedBy = requestedBy.String
	j.MaxSegments = int(maxSegments.Int64)
	j.State = StateRunning
	j.WorkerID = workerID

	now := time.Now()
	_, err = tx.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job
		   SET state = 'running', worker_id = ?, claim_time = ?, start_time = ?, update_time = ?
		 WHERE id = ?`,
		workerID, now, now, now, j.ID)
	if err != nil {
		return nil, fmt.Errorf("claim: update: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("claim: commit: %w", err)
	}
	return &j, nil
}

// ClaimNextOfType is like ClaimNext but restricted to a single job_type.
// Used by dedicated loops (e.g. the probe loop) so they never block on jobs
// of other types.
func (s *Store) ClaimNextOfType(ctx context.Context, workerID, jobType string, urgentOnly bool) (*Job, error) {
	tx, err := s.db.BeginTx(ctx, claimTxOptions)
	if err != nil {
		return nil, fmt.Errorf("claim: begin: %w", err)
	}
	defer tx.Rollback()

	var j Job
	var stage, jobURL, crawlID, topic, requestedBy sql.NullString
	var maxSegments sql.NullInt64

	elWhere, elOrder, elWhereArgs, elOrderArgs := claimEligibility(workerID, urgentOnly)
	typedArgs := append([]any{jobType, workerID}, elWhereArgs...)
	typedArgs = append(typedArgs, elOrderArgs...)
	err = tx.QueryRowContext(ctx, `/* worker-poll */
		SELECT id, job_type, stage, domain, url, crawl_id, topic, max_segments, priority, requested_by
		  FROM common_crawl_job
		 WHERE state = 'queued' AND job_type = ?
		   AND (recollection_time IS NULL OR recollection_time <= NOW())
		   AND COALESCE((SELECT enabled FROM common_crawl_worker_config WHERE worker_id = ?), 1) != 0`+
		elWhere+`
		 ORDER BY `+elOrder+` priority DESC, id
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`, typedArgs...).
		Scan(&j.ID, &j.JobType, &stage, &j.Domain, &jobURL, &crawlID, &topic, &maxSegments, &j.Priority, &requestedBy)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim: select: %w", err)
	}

	j.Stage = stage.String
	j.URL = jobURL.String
	j.CrawlID = crawlID.String
	j.Topic = topic.String
	j.RequestedBy = requestedBy.String
	j.MaxSegments = int(maxSegments.Int64)
	j.State = StateRunning
	j.WorkerID = workerID

	now := time.Now()
	_, err = tx.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job
		   SET state = 'running', worker_id = ?, claim_time = ?, start_time = ?, update_time = ?
		 WHERE id = ?`,
		workerID, now, now, now, j.ID)
	if err != nil {
		return nil, fmt.Errorf("claim: update: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("claim: commit: %w", err)
	}
	return &j, nil
}

// ---------------------------------------------------------------------------
// Progress
// ---------------------------------------------------------------------------

// SetStage records which stage a job has reached.
func (s *Store) SetStage(ctx context.Context, jobID uint64, stage string) error {
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job SET stage = ?, update_time = ? WHERE id = ?`,
		stage, time.Now(), jobID)
	if err != nil {
		return fmt.Errorf("set stage: %w", err)
	}
	return nil
}

// SetCrawlID writes back the crawl that was actually resolved, when the job was
// queued without one.
func (s *Store) SetCrawlID(ctx context.Context, jobID uint64, crawlID string) error {
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job SET crawl_id = ?, update_time = ? WHERE id = ?`,
		crawlID, time.Now(), jobID)
	if err != nil {
		return fmt.Errorf("set crawl id: %w", err)
	}
	return nil
}

// Counters carries the progress numbers a stage produces. Only the non-nil
// fields are written, so a stage never clobbers another stage's counters.
type Counters struct {
	EstPages      *int
	EstRecords    *int64
	CDXRecords    *int64
	SegmentsTotal *int
	SegmentsDone  *int
	DocsIndexed   *int
	DocsFailed    *int
}

// UpdateCounters writes whichever counters are set. This doubles as the
// worker's liveness signal while a job is running — see Heartbeat.
func (s *Store) UpdateCounters(ctx context.Context, jobID uint64, c Counters) error {
	var sets []string
	var args []any

	add := func(col string, val any) {
		sets = append(sets, col+" = ?")
		args = append(args, val)
	}
	if c.EstPages != nil {
		add("est_pages", *c.EstPages)
	}
	if c.EstRecords != nil {
		add("est_records", *c.EstRecords)
	}
	if c.CDXRecords != nil {
		add("cdx_records", *c.CDXRecords)
	}
	if c.SegmentsTotal != nil {
		add("segments_total", *c.SegmentsTotal)
	}
	if c.SegmentsDone != nil {
		add("segments_done", *c.SegmentsDone)
	}
	if c.DocsIndexed != nil {
		add("docs_indexed", *c.DocsIndexed)
	}
	if c.DocsFailed != nil {
		add("docs_failed", *c.DocsFailed)
	}
	if len(sets) == 0 {
		return nil
	}

	add("update_time", time.Now())
	args = append(args, jobID)

	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job SET `+strings.Join(sets, ", ")+` WHERE id = ?`, args...)
	if err != nil {
		return fmt.Errorf("update counters: %w", err)
	}
	return nil
}

// Finish marks a job done.
func (s *Store) Finish(ctx context.Context, jobID uint64) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job
		   SET state = 'done', stage = NULL, finish_time = ?, update_time = ?
		 WHERE id = ?`, now, now, jobID)
	if err != nil {
		return fmt.Errorf("finish job: %w", err)
	}
	return nil
}

// Fail marks a job failed with a short summary. Full detail belongs in the log.
func (s *Store) Fail(ctx context.Context, jobID uint64, msg string) error {
	if len(msg) > maxErrorText {
		msg = msg[:maxErrorText]
	}
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job
		   SET state = 'failed', error_text = ?, finish_time = ?, update_time = ?
		 WHERE id = ?`, msg, now, now, jobID)
	if err != nil {
		return fmt.Errorf("fail job: %w", err)
	}
	return nil
}

// FailWithStage marks a job failed, also recording the stage at which it stopped.
func (s *Store) FailWithStage(ctx context.Context, jobID uint64, stage, msg string) error {
	if len(msg) > maxErrorText {
		msg = msg[:maxErrorText]
	}
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job
		   SET state = 'failed', stage = ?, error_text = ?, finish_time = ?, update_time = ?
		 WHERE id = ?`, stage, msg, now, now, jobID)
	if err != nil {
		return fmt.Errorf("fail job with stage: %w", err)
	}
	return nil
}

// MarkCancelled records that a job stopped because it was asked to.
func (s *Store) MarkCancelled(ctx context.Context, jobID uint64) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job
		   SET state = 'cancelled', finish_time = ?, update_time = ?
		 WHERE id = ?`, now, now, jobID)
	if err != nil {
		return fmt.Errorf("cancel job: %w", err)
	}
	return nil
}

// IsCancelRequested reports whether Admin has asked for this job to stop. The
// runner checks it at stage boundaries, which is how a cancel takes effect when
// the worker's HTTP API could not be reached.
func (s *Store) IsCancelRequested(ctx context.Context, jobID uint64) (bool, error) {
	var state string
	err := s.db.QueryRowContext(ctx, `/* worker */
		SELECT state FROM common_crawl_job WHERE id = ?`, jobID).Scan(&state)
	if err != nil {
		return false, err
	}
	return state == StateCancelling || state == StateCancelled, nil
}

// ---------------------------------------------------------------------------
// Logging
// ---------------------------------------------------------------------------

// AppendLog writes one line to the job log. Log failures are reported to the
// caller but must never abort a job — losing a progress line is not worth
// losing a download.
func (s *Store) AppendLog(ctx context.Context, jobID uint64, level, stage, message string) error {
	if len(message) > maxLogMessage {
		message = message[:maxLogMessage]
	}
	var stageArg any
	if stage != "" {
		stageArg = stage
	}
	_, err := s.db.ExecContext(ctx, `/* worker */
		INSERT INTO common_crawl_job_log (job_id, level, stage, message, create_time)
		VALUES (?, ?, ?, ?, ?)`,
		jobID, level, stageArg, message, time.Now())
	if err != nil {
		return fmt.Errorf("append log: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Worker registration and liveness
// ---------------------------------------------------------------------------

// WorkerInfo is what a worker publishes about itself at startup.
type WorkerInfo struct {
	WorkerID     string
	Hostname     string
	PID          int
	Version      string
	APIURL       string
	PollInterval int
}

// Register creates or refreshes this worker's row. A restarted worker reuses
// its row rather than leaving a dead one behind, which is why worker_id is a
// configured name and not a per-run value.
func (s *Store) Register(ctx context.Context, info WorkerInfo) error {
	now := time.Now()

	res, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_worker
		   SET hostname = ?, pid = ?, version = ?, api_url = ?, state = 'starting',
		       current_job_id = NULL, poll_interval_seconds = ?, heartbeat_time = ?,
		       start_time = ?, last_error = NULL, update_time = ?
		 WHERE worker_id = ?`,
		info.Hostname, info.PID, info.Version, nullIfEmpty(info.APIURL),
		info.PollInterval, now, now, now, info.WorkerID)
	if err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return nil
	}

	_, err = s.db.ExecContext(ctx, `/* worker */
		INSERT INTO common_crawl_worker
		   (worker_id, hostname, pid, version, api_url, state, poll_interval_seconds,
		    heartbeat_time, start_time, create_time, update_time)
		VALUES (?, ?, ?, ?, ?, 'starting', ?, ?, ?, ?, ?)`,
		info.WorkerID, info.Hostname, info.PID, info.Version, nullIfEmpty(info.APIURL),
		info.PollInterval, now, now, now, now)
	if err != nil {
		return fmt.Errorf("register worker: insert: %w", err)
	}
	return nil
}

// Heartbeat refreshes liveness and the current state.
//
// While a job is running its progress writes already prove the worker is alive,
// so the standalone heartbeat only needs to fire when idle. Keeping it to one
// write per worker per interval — rather than one per running job — is what
// keeps this out of the query metrics.
func (s *Store) Heartbeat(ctx context.Context, workerID, state string, currentJobID uint64) error {
	var jobArg any
	if currentJobID != 0 {
		jobArg = currentJobID
	}
	now := time.Now().In(s.serverLoc)
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_worker
		   SET state = ?, current_job_id = ?, heartbeat_time = ?, update_time = ?
		 WHERE worker_id = ?`,
		state, jobArg, now, now, workerID)
	if err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	return nil
}

// SetWorkerError records a worker-level problem (not a job-level one).
func (s *Store) SetWorkerError(ctx context.Context, workerID, msg string) error {
	if len(msg) > 500 {
		msg = msg[:500]
	}
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_worker SET last_error = ?, update_time = ? WHERE worker_id = ?`,
		nullIfEmpty(msg), time.Now(), workerID)
	return err
}

// SetDiskStatus persists the latest disk space summary from CheckDisk so the
// Admin panel can display it without needing a live probe on every page load.
func (s *Store) SetDiskStatus(ctx context.Context, workerID, status string) error {
	if len(status) > 100 {
		status = status[:100]
	}
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_worker SET disk_status = ?, update_time = ? WHERE worker_id = ?`,
		nullIfEmpty(status), time.Now(), workerID)
	return err
}

// Shutdown marks a clean stop, so the dashboard can tell a planned restart from
// a crash.
func (s *Store) Shutdown(ctx context.Context, workerID string) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_worker
		   SET state = 'stopped', current_job_id = NULL, heartbeat_time = ?, update_time = ?
		 WHERE worker_id = ?`, now, now, workerID)
	return err
}

// ReclaimAbandoned requeues jobs held by workers whose heartbeat has gone
// stale. Judging staleness from the worker row rather than a per-job column is
// what lets one heartbeat cover every job a worker holds.
func (s *Store) ReclaimAbandoned(ctx context.Context, staleAfter time.Duration) (int, error) {
	cutoff := time.Now().Add(-staleAfter)

	res, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_job j
		  JOIN common_crawl_worker w ON w.worker_id = j.worker_id
		   SET j.state = 'queued', j.stage = NULL, j.worker_id = NULL,
		       j.claim_time = NULL, j.update_time = ?,
		       j.error_text = CONCAT('requeued: worker ', w.worker_id, ' stopped reporting')
		 WHERE j.state = 'running'
		   AND (w.heartbeat_time IS NULL OR w.heartbeat_time < ?)`,
		time.Now(), cutoff)
	if err != nil {
		return 0, fmt.Errorf("reclaim abandoned: %w", err)
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// ---------------------------------------------------------------------------
// Probe cache
// ---------------------------------------------------------------------------

// ProbeCacheRow is a cached probe result.
type ProbeCacheRow struct {
	CrawlID         string
	Host            string
	InCrawl         bool
	Pages           int
	PageSize        int
	Blocks          int
	EstRecords      int64
	SampleURL       string
	SampleStatus    string
	SampleTimestamp string
	ProbeTime       time.Time
}

// ProbeKey is the lookup key convention for common_crawl_probe_cache: SHA-256
// of "<crawl_id>|<host>". Defined here and in the Admin store; both must agree.
func ProbeKey(crawlID, host string) string {
	return sha256Hex(crawlID + "|" + host)
}

// WriteProbeCache records a probe result. A published crawl is immutable, so an
// existing row for the same crawl and host is refreshed rather than duplicated.
func (s *Store) WriteProbeCache(ctx context.Context, row ProbeCacheRow) error {
	key := ProbeKey(row.CrawlID, row.Host)
	now := time.Now()

	res, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_probe_cache
		   SET in_crawl = ?, pages = ?, page_size = ?, blocks = ?, est_records = ?,
		       sample_url = ?, sample_status = ?, sample_timestamp = ?,
		       probe_time = ?, update_time = ?
		 WHERE probe_key = ?`,
		row.InCrawl, row.Pages, row.PageSize, row.Blocks, row.EstRecords,
		nullIfEmpty(row.SampleURL), nullIfEmpty(row.SampleStatus), nullIfEmpty(row.SampleTimestamp),
		row.ProbeTime, now, key)
	if err != nil {
		return fmt.Errorf("page totals cache: update: %w", err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return nil
	}

	_, err = s.db.ExecContext(ctx, `/* worker */
		INSERT INTO common_crawl_probe_cache
		   (probe_key, crawl_id, host, in_crawl, pages, page_size, blocks, est_records,
		    sample_url, sample_status, sample_timestamp, probe_time, create_time, update_time)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		key, row.CrawlID, row.Host, row.InCrawl, row.Pages, row.PageSize, row.Blocks,
		row.EstRecords, nullIfEmpty(row.SampleURL), nullIfEmpty(row.SampleStatus),
		nullIfEmpty(row.SampleTimestamp), row.ProbeTime, now, now)
	if err != nil {
		return fmt.Errorf("page totals cache: insert: %w", err)
	}
	return nil
}

// UpdateProbeCacheCDXRecords records the actual CDX record count obtained from
// the CDX listing download into the probe cache row.
func (s *Store) UpdateProbeCacheCDXRecords(ctx context.Context, crawlID, host string, n int64) error {
	key := ProbeKey(crawlID, host)
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_probe_cache
		   SET cdx_records = ?, update_time = ?
		 WHERE probe_key = ?`,
		n, time.Now(), key)
	if err != nil {
		return fmt.Errorf("page totals cache: set cdx_records: %w", err)
	}
	return nil
}

// MarkProbeCacheNotInCrawl sets in_crawl=0 when a CDX listing confirms the
// domain has no pages in the crawl despite the probe saying otherwise.
func (s *Store) MarkProbeCacheNotInCrawl(ctx context.Context, crawlID, host string) error {
	key := ProbeKey(crawlID, host)
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_probe_cache
		   SET in_crawl = 0, update_time = ?
		 WHERE probe_key = ?`,
		time.Now(), key)
	if err != nil {
		return fmt.Errorf("page totals cache: mark not-in-crawl: %w", err)
	}
	return nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func nullIfEmpty(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}
