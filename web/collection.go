// web/collection.go - the Gather API: queue a Common Crawl Gather for a URL or
// domain, stop one, and read the list, detail, per-URL results and log.
//
// A Gather is one row of common_crawl_collection (see sql-schemas). The worker
// claims it from that table, so this file only writes the queued row and the
// cancel flag; every other write belongs to the worker. In this build a Gather
// downloads the WARC segments only: there is no indexing and no topic.
package main

import (
	"context"
	"database/sql"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gosearchtools/common-crawl/jobstore"
	"gosearchtools/common-crawl/pipeline"
)

// Gather depths, matching common_crawl_collection.depth.
const (
	gatherPageOnly    = 0 // the seed page only
	gatherPageLinks   = 1 // the seed page plus its same-domain links
	gatherAuto        = 2 // whole domain when small enough, else depth 1
	gatherWholeDomain = 3 // whole domain, no page limit
)

// gatherRow is one common_crawl_collection row as the pages show it.
type gatherRow struct {
	ID               uint64     `json:"id"`
	BatchID          string     `json:"batch_id"`
	State            string     `json:"state"`
	Stage            string     `json:"stage"`
	SeedURL          string     `json:"seed_url"`
	SeedDomain       string     `json:"seed_domain"`
	Depth            int        `json:"depth"`
	MaxURLs          int64      `json:"max_urls"`
	SeedCrawlID      string     `json:"seed_crawl_id"`
	OutlinksFound    int        `json:"outlinks_found"`
	OutlinksKept     int        `json:"outlinks_kept"`
	DroppedFilter    int        `json:"dropped_filter"`
	DroppedCap       int        `json:"dropped_cap"`
	ResolvedFound    int        `json:"resolved_found"`
	ResolvedMissing  int        `json:"resolved_missing"`
	SkippedRedirect  int        `json:"skipped_redirect"`
	SkippedGone      int        `json:"skipped_gone"`
	SkippedDuplicate int        `json:"skipped_duplicate"`
	FetchedOK        int        `json:"fetched_ok"`
	FetchedFailed    int        `json:"fetched_failed"`
	ErrorText        string     `json:"error_text"`
	WorkerID         string     `json:"worker_id"`
	StartTime        *time.Time `json:"start_time"`
	FinishTime       *time.Time `json:"finish_time"`
	CreateTime       time.Time  `json:"create_time"`
	TookSeconds      *int64     `json:"took_seconds"`
}

const gatherColumns = `id, COALESCE(batch_id,''), state, COALESCE(stage,''), seed_url, seed_domain,
	depth, max_urls, COALESCE(seed_crawl_id,''),
	outlinks_found, outlinks_kept, dropped_filter, dropped_cap, resolved_found, resolved_missing,
	skipped_redirect, skipped_gone, skipped_duplicate, fetched_ok, fetched_failed,
	COALESCE(error_text,''), COALESCE(worker_id,''), start_time, finish_time, create_time`

type rowScanner interface{ Scan(dest ...any) error }

func scanGather(sc rowScanner) (gatherRow, error) {
	var g gatherRow
	var start, finish sql.NullTime
	err := sc.Scan(&g.ID, &g.BatchID, &g.State, &g.Stage, &g.SeedURL, &g.SeedDomain,
		&g.Depth, &g.MaxURLs, &g.SeedCrawlID,
		&g.OutlinksFound, &g.OutlinksKept, &g.DroppedFilter, &g.DroppedCap, &g.ResolvedFound, &g.ResolvedMissing,
		&g.SkippedRedirect, &g.SkippedGone, &g.SkippedDuplicate, &g.FetchedOK, &g.FetchedFailed,
		&g.ErrorText, &g.WorkerID, &start, &finish, &g.CreateTime)
	if err != nil {
		return g, err
	}
	if start.Valid {
		t := start.Time
		g.StartTime = &t
		end := time.Now().UTC()
		if finish.Valid {
			f := finish.Time
			g.FinishTime = &f
			end = f
		}
		took := int64(end.Sub(t).Seconds())
		if took < 0 {
			took = 0
		}
		g.TookSeconds = &took
	}
	return g, nil
}

// handleGatherEnqueue queues one Gather for a typed URL or domain.
func (s *server) handleGatherEnqueue(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<16)
	seed := strings.TrimSpace(r.FormValue("url"))
	if seed == "" {
		writeError(w, "enter a URL or domain")
		return
	}
	if !strings.Contains(seed, "://") {
		seed = "https://" + seed
	}
	if len(seed) > 2048 {
		writeError(w, "that URL is too long")
		return
	}
	domain := pipeline.NormalizeToDomain(seed)
	if domain == "" || !strings.Contains(domain, ".") {
		writeError(w, "that does not look like a domain or URL")
		return
	}

	depth := gatherAuto
	if n, err := strconv.Atoi(strings.TrimSpace(r.FormValue("depth"))); err == nil && n >= 0 && n <= 3 {
		depth = n
	}
	maxURLs := map[int]int{gatherPageOnly: 1, gatherPageLinks: 2000, gatherAuto: 50000, gatherWholeDomain: math.MaxInt32}[depth]
	limit, _ := strconv.Atoi(strings.TrimSpace(r.FormValue("max")))
	switch {
	case depth == gatherAuto && (limit == 1000 || limit == 10000):
		maxURLs = limit
	case depth == gatherPageLinks && limit == 20:
		maxURLs = limit
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO common_crawl_collection
		       (state, seed_url, seed_url_hash, seed_domain, depth, max_urls, same_domain_only,
		        priority, requested_by, create_time, update_time)
		VALUES ('queued', ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)`,
		seed, jobstore.URLHash(seed), domain, depth, maxURLs, priorityDownload, s.user, now, now)
	if err != nil {
		log.Printf("gather enqueue: %v", err)
		writeError(w, "could not queue the Gather")
		return
	}
	id, _ := res.LastInsertId()
	s.kickWorkers()
	writeJSON(w, map[string]any{"ok": true, "id": id, "url": seed, "depth": depth})
}

// handleGatherCancel stops a Gather. A queued one is cancelled at once. A
// running one is flagged 'cancelling' and the worker stops it within seconds.
func (s *server) handleGatherCancel(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(strings.TrimSpace(r.FormValue("id")), 10, 64)
	if err != nil || id == 0 {
		writeError(w, "missing Gather id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE common_crawl_collection SET state = 'cancelled', finish_time = ?, update_time = ?
		 WHERE id = ? AND state = 'queued'`, now, now, id)
	if err != nil {
		log.Printf("gather cancel %d: %v", id, err)
		writeError(w, "could not stop that Gather")
		return
	}
	if n, _ := res.RowsAffected(); n > 0 {
		writeJSON(w, map[string]any{"ok": true, "state": "cancelled"})
		return
	}
	res, err = s.db.ExecContext(ctx, `
		UPDATE common_crawl_collection SET state = 'cancelling', update_time = ?
		 WHERE id = ? AND state = 'running'`, now, id)
	if err != nil {
		log.Printf("gather cancel %d: %v", id, err)
		writeError(w, "could not stop that Gather")
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		writeError(w, "that Gather is not queued or running")
		return
	}
	writeJSON(w, map[string]any{"ok": true, "state": "cancelling"})
}

// queryInt reads a non-negative integer query value, or def when missing or junk.
func queryInt(r *http.Request, name string, def int) int {
	if v := strings.TrimSpace(r.URL.Query().Get(name)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return def
}

// queryGatherID reads the id every detail endpoint takes. When it is missing the
// error response is already written and ok is false.
func queryGatherID(w http.ResponseWriter, r *http.Request) (uint64, bool) {
	id, err := strconv.ParseUint(strings.TrimSpace(r.URL.Query().Get("id")), 10, 64)
	if err != nil || id == 0 {
		writeError(w, "missing Gather id")
		return 0, false
	}
	return id, true
}

// handleGatherList returns one page of Gathers plus the header counts. The
// default view hides finished Gathers older than done_days.
func (s *server) handleGatherList(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	q := r.URL.Query()
	limit := queryInt(r, "limit", 50)
	if limit < 1 || limit > 200 {
		limit = 50
	}
	offset := queryInt(r, "offset", 0)
	doneDays := queryInt(r, "done_days", 2)

	var where []string
	var args []any
	switch strings.TrimSpace(q.Get("view")) {
	case "active":
		where = append(where, "state IN ('queued','running','cancelling')")
	case "failed":
		where = append(where, "state = 'failed'")
	case "done":
		where = append(where, "state IN ('done','cancelled')")
	case "all":
	default:
		where = append(where, `(state IN ('queued','running','cancelling','failed')
			OR COALESCE(finish_time, create_time) >= ?)`)
		args = append(args, time.Now().UTC().AddDate(0, 0, -doneDays))
	}
	if term := strings.TrimSpace(q.Get("q")); term != "" {
		where = append(where, "(seed_url LIKE ? OR seed_domain LIKE ? OR batch_id = ?)")
		like := "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(term) + "%"
		args = append(args, like, like, term)
	}
	query := `SELECT ` + gatherColumns + ` FROM common_crawl_collection`
	if len(where) > 0 {
		query += ` WHERE ` + strings.Join(where, " AND ")
	}
	query += ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args = append(args, limit, offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		log.Printf("gather list: %v", err)
		writeError(w, "could not read the Gather list")
		return
	}
	defer rows.Close()
	out := []gatherRow{}
	for rows.Next() {
		g, err := scanGather(rows)
		if err != nil {
			log.Printf("gather list: scan: %v", err)
			writeError(w, "could not read the Gather list")
			return
		}
		out = append(out, g)
	}

	var total, active, failed, done int
	if err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*),
		       COALESCE(SUM(state IN ('queued','running','cancelling')), 0),
		       COALESCE(SUM(state = 'failed'), 0),
		       COALESCE(SUM(state IN ('done','cancelled')), 0)
		  FROM common_crawl_collection`).Scan(&total, &active, &failed, &done); err != nil {
		log.Printf("gather counts: %v", err)
	}
	writeJSON(w, map[string]any{
		"rows": out, "total": total, "active": active, "failed": failed, "done": done,
		"offset": offset, "limit": limit, "has_more": len(out) == limit,
	})
}

// handleGatherDetail returns one Gather and its per-archive breakdown. The
// detail page polls it while the Gather runs.
func (s *server) handleGatherDetail(w http.ResponseWriter, r *http.Request) {
	id, ok := queryGatherID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	g, err := scanGather(s.db.QueryRowContext(ctx,
		`SELECT `+gatherColumns+` FROM common_crawl_collection WHERE id = ?`, id))
	if err == sql.ErrNoRows {
		writeError(w, "Gather not found")
		return
	}
	if err != nil {
		log.Printf("gather detail %d: %v", id, err)
		writeError(w, "could not read the Gather")
		return
	}

	type archive struct {
		CrawlID string `json:"crawl_id"`
		URLs    int    `json:"urls"`
		Fetched int    `json:"fetched"`
		Failed  int    `json:"failed"`
	}
	archives := []archive{}
	rows, err := s.db.QueryContext(ctx, `
		SELECT crawl_id, COUNT(*), COALESCE(SUM(outcome = 'fetched'), 0), COALESCE(SUM(outcome = 'fetch_failed'), 0)
		  FROM common_crawl_collection_url
		 WHERE collection_id = ? AND crawl_id IS NOT NULL
		 GROUP BY crawl_id ORDER BY crawl_id DESC`, id)
	if err != nil {
		log.Printf("gather archives %d: %v", id, err)
	} else {
		defer rows.Close()
		for rows.Next() {
			var a archive
			if rows.Scan(&a.CrawlID, &a.URLs, &a.Fetched, &a.Failed) == nil {
				archives = append(archives, a)
			}
		}
	}
	final := g.State == "done" || g.State == "failed" || g.State == "cancelled"
	writeJSON(w, map[string]any{"collection": g, "archives": archives, "final": final})
}

// handleGatherURLs returns one page of per-URL results. outcome filters them;
// "failures" is a shortcut for every kind of failure.
func (s *server) handleGatherURLs(w http.ResponseWriter, r *http.Request) {
	id, ok := queryGatherID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	limit := queryInt(r, "limit", 100)
	if limit < 1 || limit > 500 {
		limit = 100
	}
	offset := queryInt(r, "offset", 0)

	query := `SELECT id, url, is_seed, outcome, COALESCE(crawl_id,''), COALESCE(capture_timestamp,''),
		       COALESCE(capture_status,0), COALESCE(detail,'')
		  FROM common_crawl_collection_url WHERE collection_id = ?`
	args := []any{id}
	switch outcome := strings.TrimSpace(r.URL.Query().Get("outcome")); outcome {
	case "":
	case "failures":
		query += ` AND outcome IN ('fetch_failed','index_failed','not_in_cc')`
	case "pending", "not_in_cc", "redirect", "gone", "duplicate", "resolved", "fetch_failed", "fetched":
		query += ` AND outcome = ?`
		args = append(args, outcome)
	default:
		writeError(w, "unknown outcome")
		return
	}
	query += ` ORDER BY id LIMIT ? OFFSET ?`
	args = append(args, limit, offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		log.Printf("gather urls %d: %v", id, err)
		writeError(w, "could not read the URL results")
		return
	}
	defer rows.Close()
	type urlRow struct {
		ID               uint64 `json:"id"`
		URL              string `json:"url"`
		IsSeed           bool   `json:"is_seed"`
		Outcome          string `json:"outcome"`
		CrawlID          string `json:"crawl_id"`
		CaptureTimestamp string `json:"capture_timestamp"`
		CaptureStatus    int    `json:"capture_status"`
		Detail           string `json:"detail"`
	}
	out := []urlRow{}
	for rows.Next() {
		var u urlRow
		var seed int
		if err := rows.Scan(&u.ID, &u.URL, &seed, &u.Outcome, &u.CrawlID, &u.CaptureTimestamp, &u.CaptureStatus, &u.Detail); err != nil {
			continue
		}
		u.IsSeed = seed != 0
		out = append(out, u)
	}
	writeJSON(w, map[string]any{"rows": out, "offset": offset, "limit": limit, "has_more": len(out) == limit})
}

// handleGatherLog returns log lines after the given line id, for tailing.
func (s *server) handleGatherLog(w http.ResponseWriter, r *http.Request) {
	id, ok := queryGatherID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	after, _ := strconv.ParseUint(strings.TrimSpace(r.URL.Query().Get("after")), 10, 64)
	limit := queryInt(r, "limit", 200)
	if limit < 1 || limit > 1000 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, level, COALESCE(stage,''), message, create_time
		  FROM common_crawl_collection_log
		 WHERE collection_id = ? AND id > ? ORDER BY id LIMIT ?`, id, after, limit)
	if err != nil {
		log.Printf("gather log %d: %v", id, err)
		writeError(w, "could not read the log")
		return
	}
	defer rows.Close()
	type logRow struct {
		ID      uint64    `json:"id"`
		Level   string    `json:"level"`
		Stage   string    `json:"stage"`
		Message string    `json:"message"`
		Time    time.Time `json:"time"`
	}
	out := []logRow{}
	for rows.Next() {
		var l logRow
		if rows.Scan(&l.ID, &l.Level, &l.Stage, &l.Message, &l.Time) == nil {
			out = append(out, l)
		}
	}
	writeJSON(w, map[string]any{"log": out})
}
