-- common_crawl_collection_log.sql
-- Append-only progress log for a collection, tailed by the Admin detail page.
-- Pruned by its own cron entry using the same rule as job_log_prune: after
-- 7 days keep the first row, the last row, and the first row of each stage.

CREATE TABLE IF NOT EXISTS common_crawl_collection_log (
    id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    collection_id   BIGINT UNSIGNED NOT NULL,
    level           ENUM('debug','info','warn','error') NOT NULL DEFAULT 'info',
    stage           ENUM('seed_lookup','seed_fetch','outlink_extract','resolve','fetch','import') NULL,
    message         VARCHAR(1000) NOT NULL,
    create_time     DATETIME NOT NULL,
    INDEX idx_collection_id (collection_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
