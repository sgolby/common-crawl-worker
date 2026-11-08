// api.go — the worker's HTTP control API.
//
// This is a machine-to-machine API, not a user interface. Admin calls it to
// start work immediately, ask what a worker is doing right now, cancel a job
// without waiting for a stage boundary, and drain a worker before a deploy.
//
// It is advisory in one direction only. If Admin cannot reach a worker, every
// job still runs — the worker's fallback DB poll picks it up. Nothing here is a
// source of truth; the database is. That is what keeps this from being real
// coupling, and what lets a worker move to another machine without the Admin
// deployment changing.
//
// Traffic is one-directional: Admin to worker over HTTP, worker to Admin via
// the database. A worker therefore needs MySQL outbound and one inbound port,
// and neither side needs reconnect logic.
//
// Endpoints:
//
//	GET  /health              liveness only, touches nothing — safe to call
//	                          when the database is the thing that is broken
//	GET  /status              what this worker is doing, answered from memory;
//	                          also refreshes the heartbeat row as a side effect
//	POST /jobs/poll           "there is work, look now"
//	POST /jobs/{id}/cancel    stop that job now rather than at the next stage
//	POST /drain               stop claiming, finish the current job
//	POST /resume              undo a drain
package main

import (
	"bufio"
	"compress/bzip2"
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

// statusResponse is what GET /status returns. It is deliberately answerable
// without touching the database: when a worker is alive but its MySQL path is
// broken, this is the only way to find that out, and a heartbeat table alone
// cannot tell that apart from a dead process.
type statusResponse struct {
	WorkerID     string `json:"worker_id"`
	Version      string `json:"version"`
	Hostname     string `json:"hostname"`
	PID          int    `json:"pid"`
	State        string `json:"state"`
	Draining     bool   `json:"draining"`
	CurrentJob   uint64 `json:"current_job_id"`
	CurrentStage string `json:"current_stage"`

	// NutchCurrentJob/NutchCurrentStage report the independent nutch_crawl_job
	// claim loop — see the worker struct's header comment for why this worker
	// can be running one job of each kind at once.
	NutchCurrentJob   uint64 `json:"nutch_current_job_id"`
	NutchCurrentStage string `json:"nutch_current_stage"`

	UptimeSecs int64 `json:"uptime_seconds"`

	// LastDBWriteSecs is how long ago this worker last wrote to MySQL. A large
	// number here on a worker that is answering means the database path is
	// broken, not the process.
	LastDBWriteSecs int64 `json:"last_db_write_seconds"`

	PollIntervalSecs int64 `json:"poll_interval_seconds"`

	// HeartbeatWritten reports whether the side-effect heartbeat succeeded.
	HeartbeatWritten bool   `json:"heartbeat_written"`
	HeartbeatError   string `json:"heartbeat_error,omitempty"`

	// DiskFull is true when any ext4 partition has < 5 GB free.
	DiskFull   bool   `json:"disk_full,omitempty"`
	// DiskStatus is a short summary, e.g. "/ 85% /var 72%".
	DiskStatus string `json:"disk_status,omitempty"`

	// CpuStatus holds per-core (or grouped) integer percentages, e.g. [12, 45, 8, 91].
	// Nil/empty until the first sample completes (~200ms after startup).
	CpuStatus []int `json:"cpu_status,omitempty"`

	// LoadAvg is the 1-minute load average, to be read against CPUCores.
	// MemUsedMB is MemTotal minus MemAvailable.
	LoadAvg    float64 `json:"load_avg,omitempty"`
	CPUCores   int     `json:"cpu_cores,omitempty"`
	MemUsedMB  uint64  `json:"mem_used_mb,omitempty"`
	MemTotalMB uint64  `json:"mem_total_mb,omitempty"`
}

func (c *worker) startAPI() *http.Server {
	mux := http.NewServeMux()

	// /health is intentionally outside the auth check and touches nothing: it
	// must stay answerable in exactly the situations where everything else is
	// failing.
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "worker_id": c.workerID, "version": version})
	})

	mux.HandleFunc("GET /status", c.auth(c.handleStatus))
	mux.HandleFunc("POST /jobs/poll", c.auth(c.handlePoll))
	mux.HandleFunc("POST /log", c.auth(c.handleLog))
	mux.HandleFunc("POST /jobs/{id}/cancel", c.auth(c.handleCancel))
	mux.HandleFunc("POST /drain", c.auth(c.handleDrain))
	mux.HandleFunc("POST /resume", c.auth(c.handleResume))
	mux.HandleFunc("POST /config/reload", c.auth(c.handleConfigReload))
	mux.HandleFunc("GET /index/search-url", c.auth(c.handleIndexSearchURL))
	mux.HandleFunc("GET /index/check-page", c.auth(c.handleIndexCheckPage))
	mux.HandleFunc("GET /index/archives", c.auth(c.handleIndexArchives))

	srv := &http.Server{
		Addr:              c.apiAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
	}

	go func() {
		c.logger.Printf("control API listening on %s", c.apiAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			// A worker with no reachable API still works — it just falls back
			// to polling. This must not be fatal.
			c.logger.Printf("control API stopped: %v (falling back to poll-only operation)", err)
		}
	}()

	return srv
}

// auth checks the shared secret. Constant-time compare, because this is a
// credential check however unglamorous the endpoint.
func (c *worker) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if c.secret != "" {
			given := r.Header.Get("X-Common-Crawl-Secret")
			if subtle.ConstantTimeCompare([]byte(given), []byte(c.secret)) != 1 {
				http.Error(w, `{"error":"unauthorised"}`, http.StatusUnauthorized)
				return
			}
		}
		next(w, r)
	}
}

func (c *worker) handleStatus(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	resp := statusResponse{
		WorkerID:          c.workerID,
		Version:           version,
		Hostname:          hostname(),
		PID:               pid(),
		State:             c.state,
		Draining:          c.draining,
		CurrentJob:        c.currentJob,
		CurrentStage:      c.currentStage,
		NutchCurrentJob:   c.nutchCurrentJob,
		NutchCurrentStage: c.nutchCurrentStage,
		UptimeSecs:        int64(time.Since(c.startedAt).Seconds()),
		PollIntervalSecs:  int64(c.pollInterval / time.Second),
		DiskFull:          c.diskFull,
		DiskStatus:        c.diskStatus,
		CpuStatus:         c.cpuStatus,
		LoadAvg:           c.loadAvg,
		CPUCores:          runtime.NumCPU(),
		MemUsedMB:         c.memUsedMB,
		MemTotalMB:        c.memTotalMB,
	}
	if !c.lastDBWrite.IsZero() {
		resp.LastDBWriteSecs = int64(time.Since(c.lastDBWrite).Seconds())
	} else {
		resp.LastDBWriteSecs = -1
	}
	state, job := c.state, c.currentJob
	c.mu.Unlock()

	// Asking for status also refreshes the database view. That is the point of
	// the endpoint: after an outage you want one call that both answers now and
	// brings the dashboard back up to date.
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	if err := c.store.Heartbeat(ctx, c.workerID, state, job); err != nil {
		resp.HeartbeatError = err.Error()
	} else {
		resp.HeartbeatWritten = true
		c.noteDBWrite()
		resp.LastDBWriteSecs = 0
	}

	writeJSON(w, resp)
}

func (c *worker) handlePoll(w http.ResponseWriter, r *http.Request) {
	c.kick()
	c.kickNutch()
	c.kickProbe()
	c.kickRetopic()
	c.kickImportURL()
	c.kickCDXVerify()
	c.kickCollection()
	c.kickScreenshot()
	writeJSON(w, map[string]any{"ok": true, "woken": true})
}

// handleLog writes an Admin-supplied message (query parameter msg) to the
// worker's log, so Admin events can be found with journalctl.
func (c *worker) handleLog(w http.ResponseWriter, r *http.Request) {
	msg := strings.Join(strings.Fields(r.URL.Query().Get("msg")), " ")
	if len(msg) > 500 {
		msg = msg[:500]
	}
	if msg != "" {
		c.logger.Printf("admin: %s", msg)
	}
	writeJSON(w, map[string]any{"ok": true})
}

// handleCancel is shared by common_crawl_job and nutch_crawl_job IDs — the
// two ID spaces are independent (each table has its own AUTO_INCREMENT), so
// Admin's job-kind selection determines which table an id refers to, but a
// worker holding a job from either queue can be asked to stop it here.
func (c *worker) handleCancel(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		http.Error(w, `{"error":"bad job id"}`, http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	current := c.currentJob
	cancel := c.cancelCurrent
	nutchCurrent := c.nutchCurrentJob
	nutchCancel := c.nutchCancelCurrent
	retopicCurrent := c.retopicCurrentJob
	retopicCancel := c.retopicCancelCurrent
	importURLCurrent := c.importURLCurrentJob
	importURLCancel := c.importURLCancelCurrent
	cdxVerifyCurrent := c.cdxVerifyCurrentJob
	cdxVerifyCancel := c.cdxVerifyCancelCurrent
	c.mu.Unlock()

	switch {
	case cdxVerifyCurrent == id && cdxVerifyCancel != nil:
		cdxVerifyCancel()
		writeJSON(w, map[string]any{"ok": true, "applied": true, "kind": "common_crawl"})
	case importURLCurrent == id && importURLCancel != nil:
		importURLCancel()
		writeJSON(w, map[string]any{"ok": true, "applied": true, "kind": "common_crawl"})
	case retopicCurrent == id && retopicCancel != nil:
		retopicCancel()
		writeJSON(w, map[string]any{"ok": true, "applied": true, "kind": "common_crawl"})
	case current == id && cancel != nil:
		cancel()
		writeJSON(w, map[string]any{"ok": true, "applied": true, "kind": "common_crawl"})
	case nutchCurrent == id && nutchCancel != nil:
		nutchCancel()
		writeJSON(w, map[string]any{"ok": true, "applied": true, "kind": "nutch_crawl"})
	default:
		// Not ours. Admin will have set state='cancelling'; whichever worker
		// holds it picks that up at its next stage boundary.
		writeJSON(w, map[string]any{
			"ok":      true,
			"applied": false,
			"reason":  "this worker is not running that job",
		})
	}
}

func (c *worker) handleDrain(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.draining = true
	c.state = jobstore.WorkerDraining
	job := c.currentJob
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := c.store.Heartbeat(ctx, c.workerID, jobstore.WorkerDraining, job); err == nil {
		c.noteDBWrite()
	}

	writeJSON(w, map[string]any{
		"ok":                  true,
		"draining":            true,
		"finishing_job_id":    job,
		"claiming_new_paused": true,
	})
}

func (c *worker) handleResume(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.draining = false
	if c.currentJob == 0 {
		c.state = jobstore.WorkerIdle
	}
	c.mu.Unlock()

	c.kick()
	writeJSON(w, map[string]any{"ok": true, "draining": false})
}

func (c *worker) handleConfigReload(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	if err := c.reloadConfig(ctx); err != nil {
		c.logger.Printf("config reload via API failed: %v", err)
		http.Error(w, `{"error":"reload failed"}`, http.StatusInternalServerError)
		return
	}
	c.kick()
	c.kickProbe()
	c.kickRetopic()
	c.kickImportURL()
	c.kickCDXVerify()
	c.configMu.RLock()
	caps := c.capabilities
	enabled := c.enabled
	c.configMu.RUnlock()
	writeJSON(w, map[string]any{
		"ok":           true,
		"enabled":      enabled,
		"capabilities": caps,
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		// The response is already partly written; nothing useful left to do.
		_ = err
	}
}

func pid() int { return os.Getpid() }

// urlMatchKey reduces a URL to a comparison key: scheme, "www." prefix,
// fragment and trailing slash are ignored, host is lowercased.
func urlMatchKey(u string) string {
	u = strings.TrimSpace(u)
	if i := strings.Index(u, "://"); i >= 0 {
		u = u[i+3:]
	}
	if i := strings.Index(u, "#"); i >= 0 {
		u = u[:i]
	}
	host, rest := u, ""
	if i := strings.IndexAny(u, "/?"); i >= 0 {
		host, rest = u[:i], u[i:]
	}
	host = strings.TrimPrefix(strings.ToLower(host), "www.")
	return host + strings.TrimSuffix(rest, "/")
}

// handleIndexSearchURL searches the local CDX bz2 dumps for one exact URL. It
// accepts ?url= as a query parameter and returns at most one CDX record per
// crawl archive (scheme, www. and trailing slash are ignored).
func (c *worker) handleIndexSearchURL(w http.ResponseWriter, r *http.Request) {
	type hit struct {
		Crawl string `json:"crawl"`
		URL   string `json:"url"`
	}

	rawURL := strings.TrimSpace(r.URL.Query().Get("url"))
	if rawURL == "" {
		http.Error(w, `{"error":"url required"}`, http.StatusBadRequest)
		return
	}

	host := pipeline.NormalizeToDomain(rawURL)
	if host == "" {
		http.Error(w, `{"error":"cannot parse host from url"}`, http.StatusBadRequest)
		return
	}

	indexDir := c.cfg.URLDumpBaseDir
	dirName := pipeline.DirSafeName(host)

	entries, err := os.ReadDir(indexDir)
	if err != nil {
		http.Error(w, `{"error":"cannot read index dir"}`, http.StatusInternalServerError)
		return
	}

	// Exact-URL lookup: at most one hit per crawl archive.
	wantKey := urlMatchKey(rawURL)
	pathHint := ""
	if i := strings.Index(wantKey, "/"); i >= 0 {
		pathHint = wantKey[i:]
	}

	var hits []hit
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "CC-MAIN-") {
			continue
		}
		domainDir := filepath.Join(indexDir, e.Name(), dirName)
		bz2s, err := filepath.Glob(domainDir + "/page-*.jsonl.bz2")
		if err != nil || len(bz2s) == 0 {
			continue
		}
		crawl := e.Name()
		for _, bz2path := range bz2s {
			f, err := os.Open(bz2path)
			if err != nil {
				continue
			}
			found := false
			sc := bufio.NewScanner(bzip2.NewReader(f))
			sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
			for sc.Scan() {
				line := sc.Text()
				if pathHint != "" && !strings.Contains(line, pathHint) {
					continue
				}
				var rec struct {
					URL string `json:"url"`
				}
				if err := json.Unmarshal([]byte(line), &rec); err != nil || rec.URL == "" {
					continue
				}
				if urlMatchKey(rec.URL) == wantKey {
					hits = append(hits, hit{Crawl: crawl, URL: rec.URL})
					found = true
					break
				}
			}
			f.Close()
			if found {
				break
			}
		}
	}

	writeJSON(w, map[string]any{"results": hits})
}

// checkPageTimeout bounds one check-page call. Each archive costs one or two
// CDX block fetches from Common Crawl, paced, so a full set takes a while.
const checkPageTimeout = 3 * time.Minute

// handleIndexCheckPage answers "which archives hold this page" using the same
// archive set a collection uses (block index on disk, held in the in-memory
// cache). The response is slower than the other endpoints, so the server's
// write deadline is extended for this call only.
func (c *worker) handleIndexCheckPage(w http.ResponseWriter, r *http.Request) {
	rawURL := strings.TrimSpace(r.URL.Query().Get("url"))
	if rawURL == "" {
		http.Error(w, `{"error":"url required"}`, http.StatusBadRequest)
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(checkPageTimeout + 10*time.Second))

	ctx, cancel := context.WithTimeout(r.Context(), checkPageTimeout)
	defer cancel()

	all, err := pipeline.CrawlIDs(ctx, c.cfg, nil)
	if err != nil {
		http.Error(w, `{"error":"could not list the Common Crawl archives"}`, http.StatusBadGateway)
		return
	}
	onDisk := pipeline.OnDiskCrawls(c.cfg, all)
	if len(onDisk) == 0 {
		writeJSON(w, map[string]any{"archives": []pipeline.PageCapture{}, "error": "no archive has a cluster.idx on disk on this worker"})
		return
	}

	// The admin server splits the work across workers and names the archives
	// this worker is to check. Only archives held on this disk are kept.
	var chosen []string
	if want := strings.TrimSpace(r.URL.Query().Get("archives")); want != "" {
		held := make(map[string]bool, len(onDisk))
		for _, id := range onDisk {
			held[id] = true
		}
		for _, id := range strings.Split(want, ",") {
			if id = strings.TrimSpace(id); held[id] {
				chosen = append(chosen, id)
			}
		}
	} else {
		chosen = pipeline.SelectCollectionArchives(onDisk, collectionRecentArchives)
	}
	writeJSON(w, map[string]any{"archives": pipeline.CheckPage(ctx, c.cfg, nil, chosen, rawURL)})
}

// handleIndexArchives reports which archives this worker holds (cluster.idx on
// disk). The admin server uses it to divide a page check between workers.
func (c *worker) handleIndexArchives(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	all, err := pipeline.CrawlIDs(ctx, c.cfg, nil)
	if err != nil {
		http.Error(w, `{"error":"could not list the Common Crawl archives"}`, http.StatusBadGateway)
		return
	}
	onDisk := pipeline.OnDiskCrawls(c.cfg, all)
	writeJSON(w, map[string]any{"on_disk": onDisk})
}
