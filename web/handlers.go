// web/handlers.go - JSON API and file download for the Common Crawl pages.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

const (
	// Interactive jobs run ahead of long downloads (higher runs first).
	priorityInteractive = 200
	priorityDownload    = 100

	jobTypeProbe     = "probe"
	jobTypeImport    = "import"
	jobTypeImportURL = "import_url"
)

var crawlIDRe = regexp.MustCompile(`^CC-MAIN-\d{4}-\d{2}$`)

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, msg string) {
	writeJSON(w, map[string]any{"error": msg})
}

// formCrawl reads the optional crawl id and checks its shape.
func formCrawl(r *http.Request) (string, bool) {
	c := strings.TrimSpace(r.FormValue("crawl"))
	if c != "" && !crawlIDRe.MatchString(c) {
		return "", false
	}
	return c, true
}

// ---------------------------------------------------------------------------
// Probe
// ---------------------------------------------------------------------------

type probeResult struct {
	CrawlID         string `json:"crawl_id"`
	Host            string `json:"host"`
	InCrawl         bool   `json:"in_crawl"`
	Pages           int    `json:"pages"`
	EstRecords      int64  `json:"est_records"`
	CDXRecords      *int64 `json:"cdx_records,omitempty"`
	SampleURL       string `json:"sample_url,omitempty"`
	SampleStatus    string `json:"sample_status,omitempty"`
	SampleTimestamp string `json:"sample_timestamp,omitempty"`
}

// handleProbe answers from the probe cache when it can. Otherwise it queues a
// probe job and returns its id; the browser then follows the job.
func (s *server) handleProbe(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	host := pipeline.NormalizeToDomain(r.FormValue("url"))
	if host == "" || !strings.Contains(host, ".") {
		writeError(w, "that does not look like a domain or URL")
		return
	}
	crawl, ok := formCrawl(r)
	if !ok {
		writeError(w, "unknown archive name")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	if crawl == "" {
		crawl = s.latestCachedCrawl(ctx)
	}
	if crawl != "" {
		if p, found, err := s.probeFromCache(ctx, crawl, host); err != nil {
			log.Printf("probe: cache read: %v", err)
		} else if found {
			writeJSON(w, map[string]any{"cached": true, "host": host, "probe": p})
			return
		}
	}

	id, existing, err := s.queueOnce(ctx, jobTypeProbe, host, "", crawl, 0, priorityInteractive)
	if err != nil {
		log.Printf("probe: enqueue: %v", err)
		writeError(w, "could not queue the probe")
		return
	}
	s.kickWorkers()
	writeJSON(w, map[string]any{"host": host, "job_id": id, "existing": existing})
}

func (s *server) latestCachedCrawl(ctx context.Context) string {
	var c string
	err := s.db.QueryRowContext(ctx,
		`SELECT crawl_id FROM common_crawl_probe_cache ORDER BY crawl_id DESC LIMIT 1`).Scan(&c)
	if err != nil {
		return ""
	}
	return c
}

func (s *server) probeFromCache(ctx context.Context, crawl, host string) (*probeResult, bool, error) {
	var (
		p                         probeResult
		cdx                       sql.NullInt64
		sURL, sStatus, sTimestamp sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT in_crawl, pages, est_records, cdx_records, sample_url, sample_status, sample_timestamp
		  FROM common_crawl_probe_cache WHERE probe_key = ?`,
		jobstore.ProbeKey(crawl, host)).
		Scan(&p.InCrawl, &p.Pages, &p.EstRecords, &cdx, &sURL, &sStatus, &sTimestamp)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	p.CrawlID, p.Host = crawl, host
	if cdx.Valid {
		p.CDXRecords = &cdx.Int64
	}
	p.SampleURL, p.SampleStatus, p.SampleTimestamp = sURL.String, sStatus.String, sTimestamp.String
	return &p, true, nil
}

// ---------------------------------------------------------------------------
// Collect
// ---------------------------------------------------------------------------

// handleCollectDomain queues a whole-domain download of WARC files.
func (s *server) handleCollectDomain(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	host := pipeline.NormalizeToDomain(r.FormValue("domain"))
	if host == "" || !strings.Contains(host, ".") {
		writeError(w, "that does not look like a domain")
		return
	}
	crawl, ok := formCrawl(r)
	if !ok {
		writeError(w, "unknown archive name")
		return
	}
	maxSeg := 0
	if v := strings.TrimSpace(r.FormValue("max_segments")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n > 100000 {
			writeError(w, "the segment limit must be a number from 0 to 100000")
			return
		}
		maxSeg = n
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	id, existing, err := s.queueOnce(ctx, jobTypeImport, host, "", crawl, maxSeg, priorityDownload)
	if err != nil {
		log.Printf("collect-domain: enqueue: %v", err)
		writeError(w, "could not queue the download")
		return
	}
	s.kickWorkers()
	writeJSON(w, map[string]any{"host": host, "job_id": id, "existing": existing})
}

// handleCollectURL queues a download of the one WARC record holding a page.
func (s *server) handleCollectURL(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	raw := strings.TrimSpace(r.FormValue("url"))
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || len(raw) > 2000 {
		writeError(w, "enter a full URL starting with http:// or https://")
		return
	}
	crawl, ok := formCrawl(r)
	if !ok {
		writeError(w, "unknown archive name")
		return
	}
	host := pipeline.NormalizeToDomain(raw)

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	id, existing, err := s.queueOnce(ctx, jobTypeImportURL, host, raw, crawl, 0, priorityInteractive)
	if err != nil {
		log.Printf("collect-url: enqueue: %v", err)
		writeError(w, "could not queue the page download")
		return
	}
	s.kickWorkers()
	writeJSON(w, map[string]any{"host": host, "job_id": id, "existing": existing})
}

// queueOnce returns the id of an identical queued or running job when there is
// one, otherwise it inserts a new job. existing reports which happened.
func (s *server) queueOnce(ctx context.Context, jobType, domain, pageURL, crawl string, maxSeg, priority int) (uint64, bool, error) {
	var id uint64
	err := s.db.QueryRowContext(ctx, `
		SELECT id FROM common_crawl_job
		 WHERE job_type = ? AND domain = ? AND COALESCE(url, '') = ?
		   AND COALESCE(crawl_id, '') = ? AND state IN ('queued', 'running')
		 ORDER BY id DESC LIMIT 1`,
		jobType, domain, pageURL, crawl).Scan(&id)
	if err == nil {
		return id, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, false, err
	}

	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO common_crawl_job
		   (job_type, state, domain, url, crawl_id, max_segments, priority, requested_by, create_time, update_time)
		VALUES (?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?)`,
		jobType, domain, nullable(pageURL), nullable(crawl), nullableInt(maxSeg), priority,
		s.user, now, now)
	if err != nil {
		return 0, false, err
	}
	n, err := res.LastInsertId()
	if err != nil {
		return 0, false, err
	}
	return uint64(n), false, nil
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableInt(n int) any {
	if n <= 0 {
		return nil
	}
	return n
}

// ---------------------------------------------------------------------------
// Job status
// ---------------------------------------------------------------------------

type logLine struct {
	Level   string `json:"level"`
	Stage   string `json:"stage"`
	Message string `json:"message"`
	Time    string `json:"time"`
}

type fileInfo struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
	URL  string `json:"url"`
}

// handleJob reports one job's state, its recent log lines, and, once it has
// finished, the probe result or the downloaded files.
func (s *server) handleJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, "bad job id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	var (
		jobType, state, stage, domain, pageURL, crawl, errText, worker string
		total, done                                                     int
		cdx                                                             int64
	)
	err = s.db.QueryRowContext(ctx, `
		SELECT job_type, state, COALESCE(stage, ''), domain, COALESCE(url, ''), COALESCE(crawl_id, ''),
		       COALESCE(error_text, ''), COALESCE(segments_total, 0), segments_done,
		       COALESCE(cdx_records, 0), COALESCE(worker_id, '')
		  FROM common_crawl_job WHERE id = ?`, id).
		Scan(&jobType, &state, &stage, &domain, &pageURL, &crawl, &errText, &total, &done, &cdx, &worker)
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, "no such job")
		return
	}
	if err != nil {
		log.Printf("job %d: read: %v", id, err)
		writeError(w, "could not read the job")
		return
	}

	out := map[string]any{
		"id": id, "job_type": jobType, "state": state, "stage": stage, "domain": domain,
		"url": pageURL, "crawl_id": crawl, "error": errText,
		"segments_total": total, "segments_done": done, "cdx_records": cdx, "worker_id": worker,
		"log": s.jobLog(ctx, id),
	}

	finished := state == "done"
	if finished && (jobType == jobTypeProbe || jobType == jobTypeCDXVerify) && crawl != "" {
		if p, found, err := s.probeFromCache(ctx, crawl, domain); err == nil && found {
			out["probe"] = p
		}
	}
	if (finished || state == "failed" || state == "cancelled") && (jobType == jobTypeImport || jobType == jobTypeImportURL) && crawl != "" {
		out["files"] = s.listFiles(domain, crawl)
		out["files_dir"] = filepath.Join(s.warcBase, domain, crawl)
	}
	writeJSON(w, out)
}

func (s *server) jobLog(ctx context.Context, id uint64) []logLine {
	rows, err := s.db.QueryContext(ctx, `
		SELECT level, stage, message, create_time FROM (
		  SELECT id, level, COALESCE(stage, '') AS stage, message, create_time
		    FROM common_crawl_job_log WHERE job_id = ? ORDER BY id DESC LIMIT 200
		) t ORDER BY id`, id)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []logLine
	for rows.Next() {
		var l logLine
		var ts time.Time
		if err := rows.Scan(&l.Level, &l.Stage, &l.Message, &ts); err != nil {
			break
		}
		l.Time = ts.UTC().Format("15:04:05")
		out = append(out, l)
	}
	return out
}

// listFiles lists the WARC files a download left in <warcBase>/<host>/<crawl>/.
func (s *server) listFiles(host, crawl string) []fileInfo {
	if !safeName(host) || !safeName(crawl) {
		return nil
	}
	entries, err := os.ReadDir(filepath.Join(s.warcBase, host, crawl))
	if err != nil {
		return nil
	}
	var out []fileInfo
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, fileInfo{
			Name: e.Name(),
			Size: info.Size(),
			URL:  "/download/" + url.PathEscape(host) + "/" + url.PathEscape(crawl) + "/" + url.PathEscape(e.Name()),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// handleDownload sends one downloaded file. Every path element must be a plain
// name, so nothing outside the WARC directory can be reached.
func (s *server) handleDownload(w http.ResponseWriter, r *http.Request) {
	host, crawl, name := r.PathValue("host"), r.PathValue("crawl"), r.PathValue("name")
	if !safeName(host) || !safeName(crawl) || !safeName(name) {
		http.NotFound(w, r)
		return
	}
	path := filepath.Join(s.warcBase, host, crawl, name)
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Disposition", `attachment; filename="`+strings.ReplaceAll(name, `"`, "")+`"`)
	http.ServeFile(w, r, path)
}

// ---------------------------------------------------------------------------
// Archive list
// ---------------------------------------------------------------------------

// handleCrawlIDs lists the known archives (collinfo.json, newest first) and the
// ones already cached on this machine.
func (s *server) handleCrawlIDs(w http.ResponseWriter, r *http.Request) {
	var local []string
	if entries, err := os.ReadDir(s.indexDir); err == nil {
		for _, e := range entries {
			if e.IsDir() && crawlIDRe.MatchString(e.Name()) {
				local = append(local, e.Name())
			}
		}
		sort.Sort(sort.Reverse(sort.StringSlice(local)))
	}

	ids := []string{}
	if data, err := os.ReadFile(filepath.Join(s.indexDir, "collinfo.json")); err == nil {
		var entries []struct {
			ID string `json:"id"`
			To string `json:"to"`
		}
		if json.Unmarshal(data, &entries) == nil {
			sort.Slice(entries, func(i, j int) bool { return entries[i].To > entries[j].To })
			for _, e := range entries {
				if crawlIDRe.MatchString(e.ID) {
					ids = append(ids, e.ID)
				}
			}
		}
	}
	writeJSON(w, map[string]any{"crawl_ids": ids, "local_ids": local})
}

// ---------------------------------------------------------------------------
// Worker nudge
// ---------------------------------------------------------------------------

// kickWorkers asks each live worker to look for work now, instead of waiting for
// its next poll. It is best effort: a worker that cannot be reached still finds
// the job at its next poll, so failures are only logged.
func (s *server) kickWorkers() {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rows, err := s.db.QueryContext(ctx, `
			SELECT w.worker_id, w.api_url, COALESCE(c.api_secret, '')
			  FROM common_crawl_worker w
			  LEFT JOIN common_crawl_worker_config c ON c.worker_id = w.worker_id COLLATE utf8mb4_unicode_ci
			 WHERE w.api_url IS NOT NULL AND w.state <> 'stopped'
			   AND w.heartbeat_time > ?`, time.Now().UTC().Add(-10*time.Minute))
		if err != nil {
			log.Printf("kick: list workers: %v", err)
			return
		}
		type target struct{ id, api, secret string }
		var targets []target
		for rows.Next() {
			var t target
			if err := rows.Scan(&t.id, &t.api, &t.secret); err == nil {
				targets = append(targets, t)
			}
		}
		rows.Close()

		client := &http.Client{Timeout: 4 * time.Second}
		for _, t := range targets {
			secret := t.secret
			if secret == "" {
				secret = s.secret
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost,
				strings.TrimRight(t.api, "/")+"/jobs/poll", bytes.NewReader(nil))
			if err != nil {
				continue
			}
			req.Header.Set("X-Common-Crawl-Secret", secret)
			resp, err := client.Do(req)
			if err != nil {
				log.Printf("kick: worker %s: %v", t.id, err)
				continue
			}
			resp.Body.Close()
		}
	}()
}
