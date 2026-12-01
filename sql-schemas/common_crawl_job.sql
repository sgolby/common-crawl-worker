-- common_crawl_job.sql
-- Work queue for the Common Crawl collector. The Admin interface INSERTs rows
-- here; the collector (running as `crawler`, see tools/common-crawl) claims and
-- executes them. This table is the only contract between the two processes -
-- the HTTP control API is an advisory fast-path, never a source of truth.
--
-- Claiming is done with SELECT ... FOR UPDATE SKIP LOCKED on idx_claim, so
-- multiple collectors (including ones on other machines) are safe from day one.
--
-- A job whose state is 'running' but whose worker's heartbeat_time in
-- common_crawl_worker has gone stale is considered abandoned and may be reset
-- to 'queued'. There is deliberately no per-job heartbeat column - one worker
-- heartbeat covers every job it holds.

CREATE TABLE IF NOT EXISTS common_crawl_job (
    id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,

    -- probe      = existence + rough page count only, no downloads (interactive)
    -- import     = full pipeline: cdx_list -> warc_list -> download -> ingest, whole domain
    -- import_url = single-page pipeline: cdx_list -> download -> ingest, one exact URL (see `url` below)
    -- retopic    = rewrite the `topic` field on documents already in Solr
    job_type            ENUM('probe','import','import_url','retopic') NOT NULL,

    -- 'cancelling' is only used when a running job could not be cancelled via
    -- the worker's HTTP API (worker unreachable); the worker picks it up at its
    -- next stage checkpoint and moves it to 'cancelled'.
    state               ENUM('queued','running','done','failed','cancelling','cancelled')
                            NOT NULL DEFAULT 'queued',

    -- Current pipeline stage. NULL until the job is claimed.
    stage               ENUM('probe','cdx_list','warc_list','download','ingest','retopic','not_present','zero_pages','partial') NULL,

    -- Bare hostname, already normalised (ccutil.NormalizeToDomain) before insert
    domain              VARCHAR(255) NOT NULL,

    -- Exact URL for job_type='import_url' only. NULL for every other job type.
    url                 VARCHAR(2048) NULL,

    -- e.g. 'CC-MAIN-2026-30'. NULL at queue time means "resolve the latest
    -- crawl when the job is claimed" - resolved value is written back here.
    crawl_id            VARCHAR(40) NULL,

    -- Explicit topic applied to every document in this job.
    -- NULL = resolve per-URL from url_topic_map (falls back to 'no_topic').
    -- For job_type='retopic' this is the NEW topic being written.
    topic               VARCHAR(64) NULL,

    -- Cap on WARC segments downloaded (the -max flag). NULL = no cap.
    max_segments        INT UNSIGNED NULL,

    -- Higher runs first. Interactive probes are queued above long imports.
    priority            TINYINT UNSIGNED NOT NULL DEFAULT 100,

    -- Scheduled run time. Workers skip a queued job until this has passed.
    -- NULL = claim as soon as a worker is free.
    recollection_time   DATETIME NULL,

    -- Preference, not a pin. The named worker may claim the job immediately (after
    -- its own claim_delay_seconds). Every other worker only becomes eligible after
    -- the job has waited its own claim_delay_seconds + 600s, so a dead preferred
    -- worker cannot strand the job. NULL = no preference. Combine with
    -- recollection_time for "run these overnight on worker-2".
    preferred_worker_id VARCHAR(64) NULL,

    -- 1 = "do it now": ignores claim_delay_seconds, preferred_worker_id and the
    -- worker cpu_max_pct gate, and sorts ahead of everything else.
    urgent              TINYINT NOT NULL DEFAULT 0,

    -- ---- Progress counters (written by the worker as it goes) ----
    est_pages           INT UNSIGNED NULL,      -- CDX showNumPages result
    est_records         BIGINT UNSIGNED NULL,   -- blocks * ~3000, rough estimate
    cdx_records         BIGINT UNSIGNED NULL,   -- actual records listed
    segments_total      INT UNSIGNED NULL,
    segments_done       INT UNSIGNED NOT NULL DEFAULT 0,
    docs_indexed        INT UNSIGNED NOT NULL DEFAULT 0,
    docs_failed         INT UNSIGNED NOT NULL DEFAULT 0,

    -- Short failure summary for the job list. Full detail goes to
    -- common_crawl_job_log - do not put stack traces or curl commands here.
    error_text          VARCHAR(1000) NULL,

    -- Which collector holds/held this job. Matches common_crawl_worker.worker_id.
    -- No FK - worker rows may be pruned.
    worker_id           VARCHAR(64) NULL,

    -- Admin username that queued it (informational)
    requested_by        VARCHAR(100) NULL,

    claim_time          DATETIME NULL,
    start_time          DATETIME NULL,
    finish_time         DATETIME NULL,

    create_time         DATETIME NOT NULL,
    update_time         DATETIME NOT NULL,

    -- Column order matters: this is the claim query's index.
    INDEX idx_claim         (state, priority, id),
    INDEX idx_worker        (worker_id, state),
    INDEX idx_domain        (domain, create_time),
    INDEX idx_state_create  (state, create_time)

) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

--             collection.
