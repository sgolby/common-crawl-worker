-- common_crawl_worker_config.sql
-- Per-worker configuration: API secret and capability filter.
-- Rows are created by hand (or via the Admin panel) before a worker registers.
-- The worker reads its own row at startup and re-reads it on /config/reload.
--
-- If no row exists for a worker_id, the worker falls back to
-- COMMON_CRAWL_API_SECRET from its .env and accepts all job types.
--
-- capabilities: '*' = all job types; otherwise a comma-separated list of
-- accepted job_type values (probe, cdx_verify, import, import_url,
-- collection).
--
-- claim_delay_seconds: a queued job must be at least this old (measured from
-- create_time, or recollection_time if later) before this worker may claim it.
-- Remote workers = 0, the fallback worker = 60. Bypassed by job.urgent.
--
-- cpu_max_pct: stop claiming new jobs while this worker's overall CPU (5s average)
-- is at or above this value; resume 10 points lower. 0 = no gate (every host should
-- have one). Running jobs are never touched, urgent jobs are still claimed.
--
-- preferred_grace_seconds: extra wait, on top of claim_delay_seconds, before this
-- worker may take a job whose preferred_worker_id is a different worker. Keeps a
-- job on its preferred worker, but never strands it if that worker is down.
--

CREATE TABLE IF NOT EXISTS common_crawl_worker_config (
    worker_id    VARCHAR(100) NOT NULL,
    api_secret   VARCHAR(255) NOT NULL,
    capabilities VARCHAR(500) NOT NULL DEFAULT '*',
    enabled      TINYINT      NOT NULL DEFAULT 1,
    claim_delay_seconds INT   NOT NULL DEFAULT 0,
    cpu_max_pct  TINYINT      NOT NULL DEFAULT 50,
    preferred_grace_seconds INT NOT NULL DEFAULT 600,
    notes        VARCHAR(500),
    create_time  DATETIME     NOT NULL,
    update_time  DATETIME     NOT NULL,
    PRIMARY KEY (worker_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
