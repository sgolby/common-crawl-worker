// web/reports.go - JSON API for the Reports page (page totals and WARC
// downloads), the CDX total request, and stopping or requeueing a job.
package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gosearchtools/common-crawl/pipeline"
)

const (
	jobTypeCDXVerify = "cdx_verify"

	reportPageSize = 50
)

// reportFilter reads the paging offset and the optional domain filter.
func reportFilter(r *http.Request) (offset int, domain string) {
	offset, _ = strconv.Atoi(r.URL.Query().Get("offset"))
	if offset < 0 {
		offset = 0
	}
	domain = strings.ToLower(strings.TrimSpace(r.URL.Query().Get("domain")))
	return offset, domain
}

// likeContains builds a LIKE pattern that matches s literally anywhere.
func likeContains(s string) string {
	return "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s) + "%"
}

// isoTime formats a stored time for the browser. Every writer stores UTC.
func isoTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

// ---------------------------------------------------------------------------
// CDX total
// ---------------------------------------------------------------------------

// handleCDXTotal answers from the probe cache when the total is already known.
// Otherwise it queues a cdx_verify job, which lists the domain's index records
// and stores the count.
func (s *server) handleCDXTotal(w http.ResponseWriter, r *http.Request) {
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
		p, found, err := s.probeFromCache(ctx, crawl, host)
		if err != nil {
			log.Printf("cdx-total: cache read: %v", err)
		} else if found && (p.CDXRecords != nil || !p.InCrawl) {
			writeJSON(w, map[string]any{"cached": true, "host": host, "probe": p})
			return
		}
	}

	id, existing, err := s.queueOnce(ctx, jobTypeCDXVerify, host, "", crawl, 0, priorityInteractive)
	if err != nil {
		log.Printf("cdx-total: enqueue: %v", err)
		writeError(w, "could not queue the CDX total")
		return
	}
	s.kickWorkers()
	writeJSON(w, map[string]any{"host": host, "job_id": id, "existing": existing})
}

// ---------------------------------------------------------------------------
// Page totals report
// ---------------------------------------------------------------------------

type pageTotalRow struct {
	Host       string `json:"host"`
	CrawlID    string `json:"crawl_id"`
	InCrawl    bool   `json:"in_crawl"`
	EstRecords int64  `json:"est_records"`
	CDXRecords *int64 `json:"cdx_records"`
	Time       string `json:"time"`
	CDXJobID   uint64 `json:"cdx_job_id,omitempty"` // a CDX total still in progress
}

// handlePageTotals lists the probe cache, newest first: one row per domain and
// archive. It only reads; counting is started by the user.
func (s *server) handlePageTotals(w http.ResponseWriter, r *http.Request) {
	offset, domain := reportFilter(r)
	crawl := strings.TrimSpace(r.URL.Query().Get("crawl"))

	where, args := []string{"1 = 1"}, []any{}
	if domain != "" {
		where = append(where, "p.host LIKE ?")
		args = append(args, likeContains(domain))
	}
	if crawl != "" {
		where = append(where, "p.crawl_id = ?")
		args = append(args, crawl)
	}
	// One extra row tells the page whether there is a next page.
	args = append(args, reportPageSize+1, offset)

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
		SELECT p.host, p.crawl_id, p.in_crawl, p.est_records, p.cdx_records, p.probe_time,
		       COALESCE((SELECT MAX(j.id) FROM common_crawl_job j
		                  WHERE j.domain = p.host AND j.crawl_id = p.crawl_id
		                    AND j.job_type = 'cdx_verify' AND j.state IN ('queued', 'running')), 0)
		  FROM common_crawl_probe_cache p
		 WHERE `+strings.Join(where, " AND ")+`
		 ORDER BY p.probe_time DESC, p.id DESC
		 LIMIT ? OFFSET ?`, args...)
	if err != nil {
		log.Printf("page-totals: %v", err)
		writeError(w, "could not read the page totals")
		return
	}
	defer rows.Close()

	out := []pageTotalRow{}
	for rows.Next() {
		var (
			p   pageTotalRow
			cdx sql.NullInt64
			ts  time.Time
		)
		if err := rows.Scan(&p.Host, &p.CrawlID, &p.InCrawl, &p.EstRecords, &cdx, &ts, &p.CDXJobID); err != nil {
			log.Printf("page-totals: scan: %v", err)
			writeError(w, "could not read the page totals")
			return
		}
		if cdx.Valid {
			p.CDXRecords = &cdx.Int64
		}
		p.Time = isoTime(ts)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		log.Printf("page-totals: rows: %v", err)
		writeError(w, "could not read the page totals")
		return
	}
	writeReport(w, out, offset)
}

// ---------------------------------------------------------------------------
// WARC downloads report
// ---------------------------------------------------------------------------

type downloadRow struct {
	ID            uint64 `json:"id"`
	JobType       string `json:"job_type"`
	State         string `json:"state"`
	Stage         string `json:"stage"`
	Domain        string `json:"domain"`
	URL           string `json:"url"`
	CrawlID       string `json:"crawl_id"`
	Worker        string `json:"worker_id"`
	CDXRecords    int64  `json:"cdx_records"`
	SegmentsDone  int    `json:"segments_done"`
	SegmentsTotal int    `json:"segments_total"`
	Error         string `json:"error"`
	Time          string `json:"time"`
}

// handleDownloads lists the domain and single page download jobs, newest first.
func (s *server) handleDownloads(w http.ResponseWriter, r *http.Request) {
	offset, domain := reportFilter(r)

	where, args := []string{"job_type IN ('import', 'import_url')"}, []any{}
	if domain != "" {
		where = append(where, "domain LIKE ?")
		args = append(args, likeContains(domain))
	}
	args = append(args, reportPageSize+1, offset)

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, job_type, state, COALESCE(stage, ''), domain, COALESCE(url, ''), COALESCE(crawl_id, ''),
		       COALESCE(worker_id, ''), COALESCE(cdx_records, 0), segments_done, COALESCE(segments_total, 0),
		       COALESCE(error_text, ''), create_time
		  FROM common_crawl_job
		 WHERE `+strings.Join(where, " AND ")+`
		 ORDER BY id DESC
		 LIMIT ? OFFSET ?`, args...)
	if err != nil {
		log.Printf("downloads: %v", err)
		writeError(w, "could not read the download jobs")
		return
	}
	defer rows.Close()

	out := []downloadRow{}
	for rows.Next() {
		var (
			d  downloadRow
			ts time.Time
		)
		if err := rows.Scan(&d.ID, &d.JobType, &d.State, &d.Stage, &d.Domain, &d.URL, &d.CrawlID,
			&d.Worker, &d.CDXRecords, &d.SegmentsDone, &d.SegmentsTotal, &d.Error, &ts); err != nil {
			log.Printf("downloads: scan: %v", err)
			writeError(w, "could not read the download jobs")
			return
		}
		d.Time = isoTime(ts)
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		log.Printf("downloads: rows: %v", err)
		writeError(w, "could not read the download jobs")
		return
	}
	writeReport(w, out, offset)
}

// writeReport sends one page of rows. The queries ask for one row more than a
// page holds; that row is dropped here and reported as "more".
func writeReport[T any](w http.ResponseWriter, rows []T, offset int) {
	more := len(rows) > reportPageSize
	if more {
		rows = rows[:reportPageSize]
	}
	writeJSON(w, map[string]any{"rows": rows, "offset": offset, "page_size": reportPageSize, "more": more})
}

// ---------------------------------------------------------------------------
// Stop and requeue
// ---------------------------------------------------------------------------

// handleCancelJob stops a job. A queued job is cancelled outright. A running one
// moves to 'cancelling', which the worker picks up at its next stage boundary;
// asking the worker directly on top of that makes it immediate.
func (s *server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, "bad job id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE common_crawl_job SET state = 'cancelled', finish_time = ?, update_time = ?
		 WHERE id = ? AND state = 'queued'`, now, now, id)
	if err != nil {
		log.Printf("cancel job %d: %v", id, err)
		writeError(w, "could not stop that job")
		return
	}
	if n, _ := res.RowsAffected(); n > 0 {
		writeJSON(w, map[string]any{"ok": true, "state": "cancelled"})
		return
	}

	res, err = s.db.ExecContext(ctx, `
		UPDATE common_crawl_job SET state = 'cancelling', update_time = ?
		 WHERE id = ? AND state = 'running'`, now, id)
	if err != nil {
		log.Printf("cancel job %d: %v", id, err)
		writeError(w, "could not stop that job")
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		writeError(w, "that job is not queued or running")
		return
	}
	s.cancelOnWorker(ctx, id)
	writeJSON(w, map[string]any{"ok": true, "state": "cancelling"})
}

// cancelOnWorker asks the worker holding the job to stop it now. It is best
// effort: the 'cancelling' state still stops the job if the call fails.
func (s *server) cancelOnWorker(ctx context.Context, id uint64) {
	var api, secret string
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(w.api_url, ''), COALESCE(c.api_secret, '')
		  FROM common_crawl_job j
		  JOIN common_crawl_worker w ON w.worker_id = j.worker_id COLLATE utf8mb4_unicode_ci
		  LEFT JOIN common_crawl_worker_config c ON c.worker_id = w.worker_id COLLATE utf8mb4_unicode_ci
		 WHERE j.id = ?`, id).Scan(&api, &secret)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			log.Printf("cancel job %d: find worker: %v", id, err)
		}
		return
	}
	if api == "" {
		return
	}
	if secret == "" {
		secret = s.secret
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(api, "/")+"/jobs/"+strconv.FormatUint(id, 10)+"/cancel", nil)
	if err != nil {
		return
	}
	req.Header.Set("X-Common-Crawl-Secret", secret)
	resp, err := (&http.Client{Timeout: 4 * time.Second}).Do(req)
	if err != nil {
		log.Printf("cancel job %d: worker call: %v", id, err)
		return
	}
	resp.Body.Close()
}

// handleRequeueJob puts a failed or cancelled job back in the queue with the
// same domain, archive and segment limit.
func (s *server) handleRequeueJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, "bad job id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	res, err := s.db.ExecContext(ctx, `
		UPDATE common_crawl_job
		   SET state = 'queued', stage = NULL, worker_id = NULL, claim_time = NULL,
		       start_time = NULL, finish_time = NULL, error_text = NULL,
		       recollection_time = NULL, segments_total = NULL, segments_done = 0, update_time = ?
		 WHERE id = ? AND state IN ('failed', 'cancelled')`, time.Now().UTC(), id)
	if err != nil {
		log.Printf("requeue job %d: %v", id, err)
		writeError(w, "could not requeue that job")
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		writeError(w, "only a failed or cancelled job can be requeued")
		return
	}
	s.kickWorkers()
	writeJSON(w, map[string]any{"ok": true})
}
