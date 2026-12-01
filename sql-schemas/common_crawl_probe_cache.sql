-- common_crawl_probe_cache.sql
-- Cached results of probe-domain-cdx style lookups (does this host exist in a
-- given Common Crawl, and roughly how many records).
--
-- A published Common Crawl archive is immutable, so for a fixed
-- (crawl_id, host) pair these numbers never change - the cache never needs
-- invalidating within a crawl. When a NEW crawl is published, the same host is
-- simply a new row.
--
-- This is what makes the Admin Probe button feel instant: a cache hit is
-- answered synchronously by the Admin process itself and never creates a job
-- or involves a collector. Only a miss is queued.
--
-- probe_key follows the project's url_hash convention:
-- a composite UNIQUE on (crawl_id, host) would be a wide index key, so the
-- lookup key is a SHA-256 digest instead. It is the lowercase hex SHA-256 of
-- the exact string:  <crawl_id> + '|' + <host>
-- e.g. sha256('CC-MAIN-2026-30|example.com')

CREATE TABLE IF NOT EXISTS common_crawl_probe_cache (
    id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,

    -- Lowercase hex SHA-256 of '<crawl_id>|<host>'. The actual lookup key.
    probe_key           CHAR(64) NOT NULL,

    crawl_id            VARCHAR(40) NOT NULL,

    -- Bare hostname as normalised before the probe was issued
    host                VARCHAR(255) NOT NULL,

    -- Result of call 1 (pageSize=1&showNumPages=true). pages > 0 means present.
    in_crawl            TINYINT NOT NULL DEFAULT 0,
    pages               INT UNSIGNED NOT NULL DEFAULT 0,
    page_size           INT UNSIGNED NOT NULL DEFAULT 0,
    blocks              INT UNSIGNED NOT NULL DEFAULT 0,

    -- blocks * ~3000. A rough estimate only - see probe-domain-cdx's
    -- estRecordsPerBlock. Do not present this as an exact count in the UI.
    est_records         BIGINT UNSIGNED NOT NULL DEFAULT 0,

    -- Actual line count from page-*.jsonl files on disk. NULL = not yet counted.
    -- Written by the probe-cache-backfill tool after an import has run.
    cdx_records         BIGINT UNSIGNED NULL DEFAULT NULL,

    -- Result of call 2, the existence-proof fetch. Only populated for small
    -- domains (pages <= 3); NULL otherwise, which is not an error.
    sample_url          VARCHAR(2048) NULL,
    sample_status       VARCHAR(10) NULL,
    sample_timestamp    VARCHAR(20) NULL,

    -- When the live CDX call was actually made
    probe_time          DATETIME NOT NULL,

    create_time         DATETIME NOT NULL,
    update_time         DATETIME NOT NULL,

    UNIQUE KEY uq_probe_key (probe_key),
    INDEX idx_host          (host, crawl_id)

) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
