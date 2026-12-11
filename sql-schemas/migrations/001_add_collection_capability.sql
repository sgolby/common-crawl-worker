-- 001_add_collection_capability.sql
-- Lets workers with a restricted capability list claim Common Crawl Gathers.
--
-- Run this only if you set common_crawl_worker_config.capabilities to a
-- specific list (for example 'probe,import') for any worker. A worker whose
-- capabilities is '*', or that has no row in common_crawl_worker_config, already
-- claims Gathers and needs nothing.
--
-- Adds 'collection' to every restricted list that does not already have it.
-- Rows set to '*' are left alone. Safe to run more than once.
--
-- After running it, reload each worker's config (POST /config/reload on the
-- worker API) or wait for its next poll tick.

UPDATE common_crawl_worker_config
   SET capabilities = CONCAT(capabilities, ',collection'),
       update_time  = UTC_TIMESTAMP()
 WHERE capabilities <> '*'
   AND FIND_IN_SET('collection', capabilities) = 0;
