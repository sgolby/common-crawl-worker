# common-crawl-worker

A long-running Go worker that pulls pages out of [Common Crawl](https://commoncrawl.org/) so they can be indexed or used for anything else. Jobs are queued in MySQL; the worker claims them, downloads only the WARC byte ranges it needs.

## The Problem

The Common Crawl web archive is an amazing resource, but has a huge problem.
If you want to pluck 1 page out you have go through their index website, which they admit runs on 1 PC, so best of luck that it's up.🍀<br>
&nbsp;&nbsp; or you have a choice of 'There is 80TB in an s3 bucket over here' and/or enjoy figuring out Parquet format (hint AWS Athena)

This tool fixes both those issues.

- Less downloads
- picking individual pages
- domain or page range downloads

## Screenshots

<a href="https://www.appbite.com/apps/common-crawl/metmuseum-estimate.png"><img src="https://www.appbite.com/apps/common-crawl/metmuseum-estimate.png" width="320" height="218" alt="Page estimate for metmuseum.org" /></a> &nbsp;&nbsp;<a href="https://www.appbite.com/apps/common-crawl/reporting-overview.png"><img src="https://www.appbite.com/apps/common-crawl/reporting-overview.png" width="348" height="218" alt="Reporting overview" /></a>

## Status

This repository was extracted, with history, from the <a href="https://www.appbite.com/search"><img src="https://www.appbite.com/apps/appbite-logo-square-120x120-transparent.png" width="20" height="20" alt="Appbite" align="absmiddle" /></a> [Appbite Search](https://appbite.com/search) codebase.
It builds, but it is still being reorganized to be a standalone project:

- The worker also contains some hand-off code stubs for our other collection methods.
- The admin web UI (job queue, page totals, collections) is a work in progress.
- Table and variable names may change before a first release.

## What it does

- **Page estimate**: checks whether a domain exists in a given crawl and estimates its page count, without downloading any pages. Results are cached in `common_crawl_probe_cache`.
- **CDX total**: counts the domain's actual page records from the CDX index. It takes longer than an estimate and downloads no WARC files.
- **Import**: lists a domain's records from the CDX index, downloads the matching WARC segments, and indexes the pages.
- **Import URL**: the same pipeline for one exact URL.
- **Collection**: takes a seed URL, extracts its outlinks, finds each one across historical crawls, and imports the newest usable capture.

Multiple workers, including ones on other machines, can share one queue safely. Jobs are claimed with `SELECT ... FOR UPDATE SKIP LOCKED`. Each worker also exposes a small HTTP control API (`/health`, `/status`, `/jobs/poll`, `/drain`, `/resume`, cancel and config reload).

## File Outputs

- **WARC Segments**: downloaded WARC segments are stored in the `/var/warc/segments/<domain>/<archive>/` directory.
  - eg) `/var/warc/segments/example.com/CC-MAIN-2026-30/`
- **CDX Index**: the CDX index data is stored in the `cdx_index` directory.

## Requirements

- Go 1.26
- MySQL 8
- Disk space for WARC segments and CDX index data

## Disk Usage

- 34KB `indexes/collinfo.json` file, initial list of archives
- 100MB per `CC-MAIN-2026-39/` for `cluster.idx` 
- Usage then scales with website / domain size
  - ~80KB per 1,000 pages for `page-00000.jsonl.bz2` page listing
  - ~40MB per 1,000 pages for `warc.gz` file page archives (this is variable with the type of website you are collecting)

## Setup

1. Create a database and load the tables:
   
   ```
   mysql -u root -p -e "CREATE DATABASE common_crawl_appbite CHARACTER SET utf8mb4"
   ```
   
   ```
   for f in sql-schemas/*.sql; do mysql -u root -p common_crawl_appbite < "$f"; done
   ```

2. Copy `.env.example` to `.env` and fill it in. At minimum set `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `COMMON_CRAWL_WORKER_ID`, `COMMON_CRAWL_API_SECRET` 
   Change `COMMON_CRAWL_USER_AGENT=YourSearchBot/1.0 (+https://example.com/bot; crawler@example.com` to your domain.
   Never commit `.env`.

3. Build and run:
   
   ```
   go build -o common-crawl-worker ./common-crawl/cmd/common-crawl-worker
   ```
   
   ```
   ./common-crawl-worker --env-file .env
   ```
   
   `--version` prints the version. Without `--env-file` the worker reads `~/tools/.env`, then `.env` in the current directory. Variables already set in the environment win.

Use a MySQL user dedicated to the worker so its traffic can be told apart from other applications.

## Layout

| Path                                   | Contents                                                         |
| -------------------------------------- | ---------------------------------------------------------------- |
| `common-crawl/cmd/common-crawl-worker` | the worker binary                                                |
| `common-crawl/pipeline`                | CDX listing, WARC download, page parsing, Solr documents         |
| `common-crawl/jobstore`                | job queue and worker registry in MySQL                           |
| `common-crawl/langdetect`              | language detection                                               |
| `config`, `datastore`                  | environment loading and MySQL access                             |
| `shared`                               | outlink picking and topic scoring                                |
| `sql-schemas`                          | MySQL tables for the queue, workers, collections and probe cache |

## Be a good citizen

Common Crawl is a free public service. Keep `COMMON_CRAWL_REQUEST_INTERVAL_MS` and `COMMON_CRAWL_DOWNLOAD_CONCURRENCY` conservative, and set a real contact address in the user-agent string in `COMMON_CRAWL_USER_AGENT` before you run it.

## Windows Quick Launch

You can quick launch the project (once .env & mysql is set up) by just doing

`cd windows-desktop`

Run `.\run.ps1` 

It will start the webserver & worker and open Chrome on port :8088 for you.

## Windows: "running scripts is disabled on this system"

Running `.\build.ps1` on Windows can fail with:

```
File build.ps1 cannot be loaded because running scripts is disabled on this system.
```

Windows blocks unsigned PowerShell scripts by default. Either of these gets around it without changing any system setting.

Run the script for this one command only:

```
powershell -ExecutionPolicy Bypass -File .\build.ps1
```

Or skip the script and build the two programs directly:

```
go build -o .\bin\common-crawl-worker.exe .\common-crawl\cmd\common-crawl-worker
```

```
go build -o .\bin\common-crawl-appbite.exe .\web
```

## Appbite Search

This open source project is spun out of Appbite Search which you can visit here

<a href="https://www.appbite.com/search/"><img src="https://www.appbite.com/og-appbite-search-social-350x350.png" width="90" height="90" alt="Appbite" /></a>

[Appbite Search](https://www.appbite.com/search/)

## License

MIT. See [LICENSE](LICENSE).
