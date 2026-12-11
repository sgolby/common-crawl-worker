# Database

More to come.

## Worker capabilities

`common_crawl_worker_config` is a MySQL table (`sql-schemas/common_crawl_worker_config.sql`) with one optional row per worker. Its `capabilities` column limits which job types that worker may claim. The default is `'*'`, meaning all types.

A restricted list is comma separated, for example `probe,import`. The job types are:

| Job type     | What it does                                                                 | Started from                                  |
|--------------|------------------------------------------------------------------------------|-----------------------------------------------|
| `probe`      | Estimates how many pages a domain has in an archive, from the block index.   | Page Totals                                   |
| `cdx_verify` | Counts a domain's pages exactly from the CDX listing. No WARC download.      | Page Totals, "Exact CDX Count"                |
| `import`     | Downloads a domain's WARC files.                                             | Collect, "Get a domain"                       |
| `import_url` | Downloads one page's WARC record.                                            | Collect, "Get one page"                       |
| `collection` | Gather: finds a URL or a whole domain in the newest archives and downloads those pages. | Collect, "Collect a URL or domain (Gather)" |

A worker with no row in the table, or with `'*'`, claims everything and needs no changes. Workers read their row at startup and again on `POST /config/reload`.

### Migrations

One-off changes for existing installs live in `sql-schemas/migrations/`. They are not run by the setup loop, which only applies `sql-schemas/*.sql`.

- `001_add_collection_capability.sql`: adds `collection` to every worker whose capabilities is a restricted list without it. Only needed if you set a restricted list by hand. Safe to run more than once. Reload the worker's config afterwards.
