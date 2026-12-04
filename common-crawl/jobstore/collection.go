// collection.go - the worker's view of the collection job queue.
//
// This is the worker half of common_crawl_collection / _url / _log (see
// sql-schemas/common_crawl_collection*.sql). The Admin half, which enqueues and
// reads, lives in web/datastore/mysql/commoncrawlcollection.go.
//
// Deliberately a separate queue from common_crawl_job, so a burst of collections
// and a multi-hour domain import never wait on each other. It reuses this
// package's Store (the database handle) and nothing else.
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

// TypeCollection is the capability name a worker lists in
// common_crawl_worker_config.capabilities to claim collections.
const TypeCollection = "collection"

// Collection stages, matching common_crawl_collection.stage.
const (
	CollStageSeedLookup     = "seed_lookup"
	CollStageSeedFetch      = "seed_fetch"
	CollStageOutlinkExtract = "outlink_extract"
	CollStageResolve        = "resolve"
	CollStageFetch          = "fetch"
	CollStageImport         = "import"
)

// Per-URL outcomes, matching common_crawl_collection_url.outcome.
const (
	URLPending     = "pending"
	URLNotInCC     = "not_in_cc"
	URLRedirect    = "redirect"
	URLGone        = "gone"
	URLDuplicate   = "duplicate"
	URLResolved    = "resolved"
	URLFetchFailed = "fetch_failed"
	URLFetched     = "fetched"
	URLIndexed     = "indexed"
	URLIndexFailed = "index_failed"
)

// Collection is one claimed row of common_crawl_collection.
type Collection struct {
	ID             uint64
	BatchID        string
	SeedURL        string
	SeedDomain     string
	Depth          int
	MaxURLs        int
	SameDomainOnly bool
	Topic          string
	Priority       int
	RequestedBy    string
}

// CollectionCounters are the pass/fail stats written to the parent row. Every
// field is written each time, so the caller keeps the running totals.
type CollectionCounters struct {
	OutlinksFound    int
	OutlinksKept     int
	DroppedFilter    int
	DroppedCap       int
	ResolvedFound    int
	ResolvedMissing  int
	SkippedRedirect  int
	SkippedGone      int
	SkippedDuplicate int
	FetchedOK        int
	FetchedFailed    int
	DocsIndexed      int
	DocsFailed       int
}

// CollectionURL is one per-URL result row.
type CollectionURL struct {
	ID               uint64
	CollectionID     uint64
	URL              string
	IsSeed           bool
	Outcome          string
	CrawlID          string
	CaptureTimestamp string
	CaptureStatus    int
	WARCFilename     string
	WARCOffset       int64
	WARCLength       int64
	Detail           string
}

// URLHash is the project url_hash convention: lowercase hex SHA-256 of the URL
// exactly as stored.
func URLHash(rawURL string) string {
	sum := sha256.Sum256([]byte(rawURL))
	return hex.EncodeToString(sum[:])
}

// ClaimNextCollection claims the oldest highest-priority queued collection, or
// returns nil with no error when the queue is empty.
func (s *Store) ClaimNextCollection(ctx context.Context, workerID string) (*Collection, error) {
	tx, err := s.db.BeginTx(ctx, claimTxOptions)
	if err != nil {
		return nil, fmt.Errorf("collection claim: begin: %w", err)
	}
	defer tx.Rollback()

	var c Collection
	var batch, topic, requestedBy sql.NullString
	var sameDomain int

	err = tx.QueryRowContext(ctx, `/* worker-poll */
		SELECT id, batch_id, seed_url, seed_domain, depth, max_urls, same_domain_only,
		       topic, priority, requested_by
		  FROM common_crawl_collection
		 WHERE state = 'queued'
		   AND COALESCE((SELECT enabled FROM common_crawl_worker_config WHERE worker_id = ?), 1) != 0
		 ORDER BY priority DESC, id
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`, workerID).
		Scan(&c.ID, &batch, &c.SeedURL, &c.SeedDomain, &c.Depth, &c.MaxURLs, &sameDomain,
			&topic, &c.Priority, &requestedBy)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("collection claim: select: %w", err)
	}

	c.BatchID = batch.String
	c.Topic = topic.String
	c.RequestedBy = requestedBy.String
	c.SameDomainOnly = sameDomain != 0

	now := time.Now()
	if _, err := tx.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection
		   SET state = 'running', worker_id = ?, claim_time = ?, start_time = ?, update_time = ?
		 WHERE id = ?`, workerID, now, now, now, c.ID); err != nil {
		return nil, fmt.Errorf("collection claim: update: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("collection claim: commit: %w", err)
	}
	return &c, nil
}

// CollectionSetStage records which stage a collection has reached.
func (s *Store) CollectionSetStage(ctx context.Context, id uint64, stage string) error {
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection SET stage = ?, update_time = ? WHERE id = ?`,
		stage, time.Now(), id)
	if err != nil {
		return fmt.Errorf("collection set stage: %w", err)
	}
	return nil
}

// CollectionSetSeedArchive records the archive the seed capture came from.
func (s *Store) CollectionSetSeedArchive(ctx context.Context, id uint64, crawlID, timestamp string) error {
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection
		   SET seed_crawl_id = ?, seed_timestamp = ?, update_time = ? WHERE id = ?`,
		crawlID, timestamp, time.Now(), id)
	if err != nil {
		return fmt.Errorf("collection set seed archive: %w", err)
	}
	return nil
}

// CollectionWriteCounters writes every pass/fail counter. Doubles as the
// liveness signal while a collection runs, like UpdateCounters does for jobs.
func (s *Store) CollectionWriteCounters(ctx context.Context, id uint64, c CollectionCounters) error {
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection
		   SET outlinks_found = ?, outlinks_kept = ?, dropped_filter = ?, dropped_cap = ?,
		       resolved_found = ?, resolved_missing = ?, skipped_redirect = ?, skipped_gone = ?,
		       skipped_duplicate = ?, fetched_ok = ?, fetched_failed = ?,
		       docs_indexed = ?, docs_failed = ?, update_time = ?
		 WHERE id = ?`,
		c.OutlinksFound, c.OutlinksKept, c.DroppedFilter, c.DroppedCap,
		c.ResolvedFound, c.ResolvedMissing, c.SkippedRedirect, c.SkippedGone,
		c.SkippedDuplicate, c.FetchedOK, c.FetchedFailed, c.DocsIndexed, c.DocsFailed,
		time.Now(), id)
	if err != nil {
		return fmt.Errorf("collection write counters: %w", err)
	}
	return nil
}

// CollectionFinish marks a collection done.
func (s *Store) CollectionFinish(ctx context.Context, id uint64) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection
		   SET state = 'done', stage = NULL, finish_time = ?, update_time = ?
		 WHERE id = ?`, now, now, id)
	if err != nil {
		return fmt.Errorf("collection finish: %w", err)
	}
	return nil
}

// CollectionFail marks a collection failed with a short summary. Full detail
// belongs in the log.
func (s *Store) CollectionFail(ctx context.Context, id uint64, msg string) error {
	if len(msg) > maxErrorText {
		msg = msg[:maxErrorText]
	}
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection
		   SET state = 'failed', error_text = ?, finish_time = ?, update_time = ?
		 WHERE id = ?`, msg, now, now, id)
	if err != nil {
		return fmt.Errorf("collection fail: %w", err)
	}
	return nil
}

// CollectionMarkCancelled records that a collection stopped because it was asked to.
func (s *Store) CollectionMarkCancelled(ctx context.Context, id uint64) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection
		   SET state = 'cancelled', finish_time = ?, update_time = ?
		 WHERE id = ?`, now, now, id)
	if err != nil {
		return fmt.Errorf("collection cancel: %w", err)
	}
	return nil
}

// CollectionIsCancelRequested reports whether Admin has asked this collection to stop.
func (s *Store) CollectionIsCancelRequested(ctx context.Context, id uint64) (bool, error) {
	var state string
	err := s.db.QueryRowContext(ctx, `/* worker */
		SELECT state FROM common_crawl_collection WHERE id = ?`, id).Scan(&state)
	if err != nil {
		return false, err
	}
	return state == StateCancelling || state == StateCancelled, nil
}

// CollectionAppendLog writes one progress line. Never abort a collection over a
// failed log write.
func (s *Store) CollectionAppendLog(ctx context.Context, id uint64, level, stage, message string) error {
	if len(message) > maxLogMessage {
		message = message[:maxLogMessage]
	}
	var stageArg any
	if stage != "" {
		stageArg = stage
	}
	_, err := s.db.ExecContext(ctx, `/* worker */
		INSERT INTO common_crawl_collection_log (collection_id, level, stage, message, create_time)
		VALUES (?, ?, ?, ?, ?)`, id, level, stageArg, message, time.Now())
	if err != nil {
		return fmt.Errorf("collection append log: %w", err)
	}
	return nil
}

// CollectionInsertURL adds one per-URL row and returns its id. A URL already in
// this collection (same url_hash) is ignored and returns id 0, so a re-run or a
// duplicate link is not an error.
func (s *Store) CollectionInsertURL(ctx context.Context, u CollectionURL) (uint64, error) {
	now := time.Now()
	res, err := s.db.ExecContext(ctx, `/* worker */
		INSERT IGNORE INTO common_crawl_collection_url
		  (collection_id, url, url_hash, is_seed, outcome, crawl_id, capture_timestamp,
		   capture_status, warc_filename, warc_offset, warc_length, detail, create_time, update_time)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		u.CollectionID, u.URL, URLHash(u.URL), boolToInt(u.IsSeed), orPending(u.Outcome),
		nullIfEmpty(u.CrawlID), nullIfEmpty(u.CaptureTimestamp), nullIfZero(u.CaptureStatus),
		nullIfEmpty(u.WARCFilename), nullIfZero64(u.WARCOffset), nullIfZero64(u.WARCLength),
		nullIfEmpty(truncate(u.Detail, 255)), now, now)
	if err != nil {
		return 0, fmt.Errorf("collection insert url: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("collection insert url id: %w", err)
	}
	return uint64(id), nil
}

// CollectionInsertURLs adds many per-URL rows with multi-row inserts, for a
// collection that selects thousands of pages at once. A URL already in the
// collection is ignored. Rows are not read back, so later updates address them
// by collection and URL (CollectionUpdateURL with ID 0).
func (s *Store) CollectionInsertURLs(ctx context.Context, rows []CollectionURL) error {
	const perStatement = 500
	now := time.Now()

	for start := 0; start < len(rows); start += perStatement {
		end := start + perStatement
		if end > len(rows) {
			end = len(rows)
		}
		chunk := rows[start:end]

		var b strings.Builder
		b.WriteString(`/* worker */
		INSERT IGNORE INTO common_crawl_collection_url
		  (collection_id, url, url_hash, is_seed, outcome, crawl_id, capture_timestamp,
		   capture_status, warc_filename, warc_offset, warc_length, detail, create_time, update_time)
		VALUES `)
		args := make([]any, 0, len(chunk)*14)
		for i, u := range chunk {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
			args = append(args, u.CollectionID, u.URL, URLHash(u.URL), boolToInt(u.IsSeed), orPending(u.Outcome),
				nullIfEmpty(u.CrawlID), nullIfEmpty(u.CaptureTimestamp), nullIfZero(u.CaptureStatus),
				nullIfEmpty(u.WARCFilename), nullIfZero64(u.WARCOffset), nullIfZero64(u.WARCLength),
				nullIfEmpty(truncate(u.Detail, 255)), now, now)
		}
		if _, err := s.db.ExecContext(ctx, b.String(), args...); err != nil {
			return fmt.Errorf("collection insert urls: %w", err)
		}
	}
	return nil
}

// CollectionUpdateURL writes a per-URL row's outcome and the capture chosen for
// it. Empty strings and zero numbers leave the existing column alone.
func (s *Store) CollectionUpdateURL(ctx context.Context, u CollectionURL) error {
	var sets []string
	var args []any
	add := func(col string, val any) {
		sets = append(sets, col+" = ?")
		args = append(args, val)
	}

	add("outcome", orPending(u.Outcome))
	if u.CrawlID != "" {
		add("crawl_id", u.CrawlID)
	}
	if u.CaptureTimestamp != "" {
		add("capture_timestamp", u.CaptureTimestamp)
	}
	if u.CaptureStatus != 0 {
		add("capture_status", u.CaptureStatus)
	}
	if u.WARCFilename != "" {
		add("warc_filename", u.WARCFilename)
		add("warc_offset", u.WARCOffset)
		add("warc_length", u.WARCLength)
	}
	if u.Detail != "" {
		add("detail", truncate(u.Detail, 255))
	}
	add("update_time", time.Now())

	// A row is addressed by its id, or by collection and URL for rows that were
	// bulk-inserted and whose ids were never read back.
	where := "id = ?"
	if u.ID != 0 {
		args = append(args, u.ID)
	} else {
		where = "collection_id = ? AND url_hash = ?"
		args = append(args, u.CollectionID, URLHash(u.URL))
	}

	_, err := s.db.ExecContext(ctx, `/* worker */
		UPDATE common_crawl_collection_url SET `+strings.Join(sets, ", ")+` WHERE `+where, args...)
	if err != nil {
		return fmt.Errorf("collection update url: %w", err)
	}
	return nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func orPending(outcome string) string {
	if outcome == "" {
		return URLPending
	}
	return outcome
}

func nullIfZero(n int) any {
	if n == 0 {
		return nil
	}
	return n
}

func nullIfZero64(n int64) any {
	if n == 0 {
		return nil
	}
	return n
}

func truncate(s string, max int) string {
	if len(s) > max {
		return s[:max]
	}
	return s
}
