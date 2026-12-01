-- common_crawl_collection.sql
-- One row per "collect this seed URL plus its outlinks" request (depth 1).
-- This table is also the work queue for the collection job type; it is
-- deliberately separate from common_crawl_job so the two never share load.
--
-- Grouping rule: the Admin list shows ONLY this table. Stages are columns and
-- log entries here, never separate job rows. Per-URL results live in
-- common_crawl_collection_url and are never queued as jobs.
--
-- batch_id is set only when several seeds are submitted together. Format is
-- the project batch pattern: a date plus 4 random uppercase letters,
-- e.g. 20261002-QKTM.
--
-- seed_url_hash is the project url_hash convention: lowercase hex SHA-256 of
-- the seed URL exactly as stored. NOT unique, the same seed can be collected
-- again later.
--
-- state:
--   queued, running, done, failed, cancelling, cancelled
-- stage:
--   seed_lookup     find the seed in the CDX indexes, pick newest 200
--   seed_fetch      read the seed WARC record by filename/offset/length
--   outlink_extract extract outlinks, apply same-domain filter and cap
--   resolve         per-URL index lookups across archives
--   fetch           fetch the chosen WARC byte ranges (one task per archive)
--   import          write documents to Solr
--
-- Counters are the pass/fail stats shown on the Admin list line.
--   outlinks_found      all outlinks extracted from the seed page
--   outlinks_kept       after de-duplication and same-domain filter and cap
--   dropped_filter      removed by the same-domain filter or de-duplication
--   dropped_cap         removed because outlinks_kept hit max_urls
--   resolved_found      kept URLs with a usable capture in some archive
--   resolved_missing    kept URLs in no archive (the true gaps)
--   skipped_redirect    newest capture was a redirect
--   skipped_gone        newest capture was 404 or 410
--   skipped_duplicate   same digest already collected earlier
--   fetched_ok / fetched_failed   WARC range fetch results
--   docs_indexed / docs_failed    Solr import results

CREATE TABLE IF NOT EXISTS common_crawl_collection (
    id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    batch_id            VARCHAR(40) NULL,
    state               ENUM('queued','running','done','failed','cancelling','cancelled')
                            NOT NULL DEFAULT 'queued',
    stage               ENUM('seed_lookup','seed_fetch','outlink_extract','resolve','fetch','import') NULL,

    seed_url            VARCHAR(2048) NOT NULL,
    seed_url_hash       CHAR(64) NOT NULL,
    seed_domain         VARCHAR(255) NOT NULL,
    depth               TINYINT UNSIGNED NOT NULL DEFAULT 1,
    max_urls            INT UNSIGNED NOT NULL DEFAULT 2000,
    same_domain_only    TINYINT NOT NULL DEFAULT 1,
    topic               VARCHAR(64) NULL,

    seed_crawl_id       VARCHAR(40) NULL,
    seed_timestamp      VARCHAR(20) NULL,

    outlinks_found      INT UNSIGNED NOT NULL DEFAULT 0,
    outlinks_kept       INT UNSIGNED NOT NULL DEFAULT 0,
    dropped_filter      INT UNSIGNED NOT NULL DEFAULT 0,
    dropped_cap         INT UNSIGNED NOT NULL DEFAULT 0,
    resolved_found      INT UNSIGNED NOT NULL DEFAULT 0,
    resolved_missing    INT UNSIGNED NOT NULL DEFAULT 0,
    skipped_redirect    INT UNSIGNED NOT NULL DEFAULT 0,
    skipped_gone        INT UNSIGNED NOT NULL DEFAULT 0,
    skipped_duplicate   INT UNSIGNED NOT NULL DEFAULT 0,
    fetched_ok          INT UNSIGNED NOT NULL DEFAULT 0,
    fetched_failed      INT UNSIGNED NOT NULL DEFAULT 0,
    docs_indexed        INT UNSIGNED NOT NULL DEFAULT 0,
    docs_failed         INT UNSIGNED NOT NULL DEFAULT 0,

    priority            TINYINT UNSIGNED NOT NULL DEFAULT 100,
    error_text          VARCHAR(1000) NULL,
    worker_id           VARCHAR(64) NULL,
    requested_by        VARCHAR(100) NULL,
    claim_time          DATETIME NULL,
    start_time          DATETIME NULL,
    finish_time         DATETIME NULL,
    create_time         DATETIME NOT NULL,
    update_time         DATETIME NOT NULL,

    INDEX idx_claim         (state, priority, id),
    INDEX idx_worker        (worker_id, state),
    INDEX idx_batch         (batch_id, id),
    INDEX idx_seed_hash     (seed_url_hash),
    INDEX idx_seed_domain   (seed_domain, create_time),
    INDEX idx_state_create  (state, create_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
