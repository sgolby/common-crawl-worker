-- common_crawl_job_log.sql
-- Append-only progress log for common_crawl_job rows. This is what the Admin
-- job panel tails, so it is also the user-visible explanation of a long wait -
-- Common Crawl 503/retry messages land here, which is why a two-minute probe
-- shows as visible retries rather than a frozen spinner.
--
-- Ordering is by id, not by create_time: several lines can share a second and
-- AUTO_INCREMENT already gives the true write order.
--
-- Append-only, so there is no update_time.
-- No FK on job_id - old job rows get pruned.

CREATE TABLE IF NOT EXISTS common_crawl_job_log (
    id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,

    job_id          BIGINT UNSIGNED NOT NULL,

    level           ENUM('debug','info','warn','error') NOT NULL DEFAULT 'info',

    -- Stage the message was emitted from; matches common_crawl_job.stage.
    stage           ENUM('probe','cdx_list','warc_list','download','ingest','retopic','not_present','zero_pages','partial') NULL,

    -- One line. Long payloads (raw JSON, response bodies) must be truncated
    -- by the writer before insert.
    message         VARCHAR(1000) NOT NULL,

    create_time     DATETIME NOT NULL,

    -- Tail query: WHERE job_id = ? AND id > ? ORDER BY id
    INDEX idx_job_id    (job_id, id)

) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
