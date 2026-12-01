-- common_crawl_collection_url.sql
-- One row per URL a collection resolved (the seed plus its kept outlinks).
-- Never queued as jobs: this is result detail for the collection detail page.
--
-- Retention: rows are deleted 30 days after the parent collection's
-- finish_time. The parent row and its headline counters are kept. Runs as its
-- own cron entry, separate from job_log_prune.
--
-- url_hash is the project url_hash convention: lowercase hex SHA-256 of the
-- URL exactly as stored. UNIQUE with collection_id so a URL appears once per
-- collection.
--
-- is_seed is 1 for the seed URL itself, 0 for outlinks.
--
-- outcome:
--   pending        not yet resolved
--   not_in_cc      in no archive (a true gap)
--   redirect       newest capture was a redirect, skipped by policy
--   gone           newest capture was 404 or 410, skipped by policy
--   duplicate      same digest already collected earlier, skipped
--   resolved       capture chosen, not yet fetched
--   fetch_failed   WARC range fetch failed
--   fetched        WARC record fetched, not yet imported
--   indexed        written to Solr
--   index_failed   Solr import failed
--
-- crawl_id and the warc_* columns describe the capture that was chosen
-- (newest 200). digest is the CDX content digest, used for the unchanged check.
-- archives_with_200 is how many archives held a 200 for this URL, which shows
-- how patchy coverage is.

CREATE TABLE IF NOT EXISTS common_crawl_collection_url (
    id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    collection_id       BIGINT UNSIGNED NOT NULL,
    url                 VARCHAR(2048) NOT NULL,
    url_hash            CHAR(64) NOT NULL,
    is_seed             TINYINT NOT NULL DEFAULT 0,
    outcome             ENUM('pending','not_in_cc','redirect','gone','duplicate','resolved',
                             'fetch_failed','fetched','indexed','index_failed')
                            NOT NULL DEFAULT 'pending',

    crawl_id            VARCHAR(40) NULL,
    capture_timestamp   VARCHAR(20) NULL,
    capture_status      SMALLINT UNSIGNED NULL,
    digest              CHAR(32) NULL,
    warc_filename       VARCHAR(255) NULL,
    warc_offset         BIGINT UNSIGNED NULL,
    warc_length         INT UNSIGNED NULL,
    archives_with_200   TINYINT UNSIGNED NULL,

    detail              VARCHAR(255) NULL,
    create_time         DATETIME NOT NULL,
    update_time         DATETIME NOT NULL,

    UNIQUE KEY uq_collection_url (collection_id, url_hash),
    INDEX idx_collection_outcome (collection_id, outcome, id),
    INDEX idx_url_hash           (url_hash, crawl_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
