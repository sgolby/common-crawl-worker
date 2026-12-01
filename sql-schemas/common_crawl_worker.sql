-- common_crawl_worker.sql
-- Registry and liveness record for Common Crawl collector processes.
-- A collector writes its row on startup, refreshes heartbeat_time on a timer,
-- and sets state='stopped' on clean shutdown (so the dashboard can tell a
-- planned restart from a crash).
--
-- This table is also the service registry: api_url is how the Admin interface
-- finds a worker's HTTP control API. There is no config file listing workers,
-- which is what lets a collector be moved to another machine without touching
-- the Admin deployment.
--
-- Liveness has three distinguishable states once the control API is consulted:
--   responds + fresh heartbeat        -> healthy
--   responds + stale heartbeat        -> alive, but its MySQL path is broken
--   connection refused / times out    -> process down, or wedged
-- The heartbeat alone cannot separate the middle case; that is the point of
-- the API.
--
-- worker_id is the configured instance name (e.g. 'worker-1'), NOT a
-- per-run value - a restarted collector reuses its row rather than leaving a
-- dead one behind.

CREATE TABLE IF NOT EXISTS common_crawl_worker (
    id                      BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,

    -- Stable configured instance name. Natural key, UNIQUE not PK.
    worker_id               VARCHAR(64) NOT NULL,

    hostname                VARCHAR(255) NOT NULL DEFAULT '',
    pid                     INT UNSIGNED NULL,

    -- Collector binary version string, for spotting a box left un-upgraded
    version                 VARCHAR(40) NOT NULL DEFAULT '',

    -- Base URL of this worker's HTTP control API, e.g. 'http://worker-host:8710'.
    -- Written at registration. NULL means the worker has no reachable API and
    -- can only be driven by its fallback DB poll.
    api_url                 VARCHAR(255) NULL,

    state                   ENUM('starting','idle','busy','draining','stopped')
                                NOT NULL DEFAULT 'starting',

    -- Job currently held, if any. No FK - job rows get pruned.
    current_job_id          BIGINT UNSIGNED NULL,

    -- Which claim loop current_job_id belongs to. A worker process runs two
    -- independent claim loops (common_crawl_job for the Common Crawl WARC
    -- pipeline, nutch_crawl_job for live Nutch crawls) - this disambiguates
    -- which table current_job_id is a row in. NULL when idle.
    current_job_kind        ENUM('common_crawl','nutch_crawl') NULL,

    -- Fallback DB poll interval this worker is actually running with. Recorded
    -- so the dashboard shows the real value, not the one you think is deployed.
    poll_interval_seconds   SMALLINT UNSIGNED NOT NULL DEFAULT 60,

    -- Last successful DB write. A running job's progress write counts as a
    -- heartbeat; the standalone heartbeat only fires when idle.
    heartbeat_time          DATETIME NULL,

    start_time              DATETIME NULL,

    -- Last fatal-ish error the worker reported about itself (not about a job)
    last_error              VARCHAR(500) NULL,

    -- Latest disk-space summary from CheckDisk, e.g. "/ 1% /var 85%".
    -- Updated by runDiskCheck every 60 s so Admin can display it without probing.
    disk_status             VARCHAR(100) NULL,

    create_time             DATETIME NOT NULL,
    update_time             DATETIME NOT NULL,

    UNIQUE KEY uq_worker_id (worker_id),
    INDEX idx_state         (state, heartbeat_time)

) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
