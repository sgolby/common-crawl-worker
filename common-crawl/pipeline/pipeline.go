// pipeline.go — shared types for the Common Crawl import pipeline.
//
// This package holds the stage logic behind the Admin-driven Common Crawl
// import: probe, CDX listing, WARC segment listing, segment download, and
// Solr ingest. It is a port of the proven CLI tools in
// linux-server/scripts/common-crawl/go/, restructured so the same code can be
// driven by a long-running worker instead of a one-shot process:
//
//   - progress and errors go to a Logger rather than os.Stderr
//   - every stage takes a context.Context and can be cancelled mid-run
//   - topic resolution uses an *sql.DB rather than shelling out to the mysql CLI
//   - filesystem roots are explicit parameters, not derived from $HOME
//
// The CLI tools are deliberately left untouched. Until they are collapsed into
// thin wrappers over this package, the logic exists in both places — see
// .notes/ARCHITECTURE.md.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"
)


// ErrDiskFull is returned when a disk check shows less than MinFreeGB free on
// any ext4 partition. The worker treats it as a hard stop — the job is marked
// failed rather than retried, and no further jobs are claimed until space is
// available.
var ErrDiskFull = errors.New("disk full")

// ErrRateLimited marks an error as caused by Common Crawl's CDN blocking or
// throttling us (403/429/5xx), rather than a bad request or an absent
// domain. Wrap it with fmt.Errorf("...: %w", ErrRateLimited) at the point a
// stage gives up specifically for that reason, so the worker can tell
// "genuinely nothing there" apart from "we got banned" and back off between
// jobs instead of hammering the CDN with the next one straight away.
var ErrRateLimited = errors.New("rate limited by Common Crawl")

// Stage names. These match the ENUM values in common_crawl_job.stage and
// common_crawl_job_log.stage — do not change one without the other.
const (
	StageProbe      = "probe"
	StageCDXList    = "cdx_list"
	StageWARCList   = "warc_list"
	StageDownload   = "download"
	StageIngest     = "ingest"
	StageRetopic    = "retopic"
	StageNotPresent = "not_present" // probe: domain absent from this crawl (not an error)
	StageZeroPages  = "zero_pages"  // cdx_verify: domain absent or has 0 pages in this crawl
	StagePartial    = "partial"     // import: completed but some segments had download errors
	StageDiskFull   = "disk_full"   // job refused because a partition has < MinFreeGB free
)

// Log levels, matching common_crawl_job_log.level.
const (
	LevelDebug = "debug"
	LevelInfo  = "info"
	LevelWarn  = "warn"
	LevelError = "error"
)

// Logger receives human-readable progress from a stage. The worker implements
// this by writing to common_crawl_job_log, which is what the Admin panel tails —
// so these messages are user-visible. Write them accordingly: a Common Crawl
// 503 retry belongs here, because it is the explanation for a long wait.
type Logger interface {
	Log(level, stage, message string)
}

// LogFunc adapts a plain function to Logger.
type LogFunc func(level, stage, message string)

func (f LogFunc) Log(level, stage, message string) { f(level, stage, message) }

// DiscardLogger throws progress away. Useful in tests.
var DiscardLogger Logger = LogFunc(func(string, string, string) {})

// logf is the internal convenience wrapper. A nil Logger is tolerated so
// callers never have to guard.
func logf(lg Logger, level, stage, format string, args ...any) {
	if lg == nil {
		return
	}
	lg.Log(level, stage, fmt.Sprintf(format, args...))
}

// Config holds the environment-dependent paths and endpoints. Everything the
// old CLI tools derived from $HOME or hardcoded constants is explicit here, so
// a worker running as `crawler` and a worker running as anything else behave
// identically as long as they are configured identically.
type Config struct {
	// URLDumpBaseDir is the root for CDX listings and the collinfo.json cache,
	// e.g. /var/warc/indexes. Per-crawl subdirs sit alongside cluster.idx.
	URLDumpBaseDir string

	// WARCBaseDir is where downloaded segments land, e.g. /var/warc/segments.
	WARCBaseDir string

	// ClusterIdxBaseDir caches cluster.idx per crawl — roughly 250MB each, and
	// immutable once a crawl is published. Defaults to /var/warc/indexes,
	// shared with the standalone CLI tools so a cluster.idx is never fetched twice.
	ClusterIdxBaseDir string

	// SolrURL is the Solr base URL, e.g. http://localhost:8983 (no /solr).
	SolrURL string

	// SolrCore is the core to index into, e.g. "nutch".
	SolrCore string

	// UserAgent identifies us to Common Crawl. Keep a contact address in it.
	UserAgent string

	// NutchScriptsDir is where linux-server/scripts/nutch/crawl-{direct,bulk,
	// spider}.sh are deployed, e.g. /home/crawler/scripts/nutch. Empty means
	// the caller falls back to that same default — see nutchScriptsDir() in
	// cmd/common-crawl-worker/nutchrunner.go.
	NutchScriptsDir string

	// NutchVarDir is the base directory for Nutch crawl data.
	// Segments live at <NutchVarDir>/crawldata/<class>/segments/.
	// Default: /var/nutch. Set via NUTCH_VAR_DIR.
	NutchVarDir string

	// OutlinkExtractorBin is the path to the outlinks-extractor binary.
	// Runs after each crawl to push external outlinks into Solr.
	// Default: ~/tools/bin/outlinks-extractor. Set via OUTLINK_EXTRACTOR_BIN.
	// Empty string disables outlink extraction.
	OutlinkExtractorBin string

	// DownloadConcurrency is how many WARC segment HTTP Range requests run in
	// parallel inside DownloadSegments. 0 or 1 means serial. Default 1.
	// Set via COMMON_CRAWL_DOWNLOAD_CONCURRENCY.
	DownloadConcurrency int

	// WARCWholeFileThreshold: when a single WARC file contributes at least this
	// many segments, download the whole file and extract ranges locally rather
	// than issuing one range request per segment. 0 disables. Default 300.
	WARCWholeFileThreshold int

	// RangeCoalesceGapMB: merge adjacent range requests from the same WARC file
	// when the gap between them is smaller than this many megabytes. 0 disables.
	// Default 1.
	RangeCoalesceGapMB int

	// CommonCrawlBaseURL overrides the default data.commoncrawl.org endpoint.
	// Set to "https://commoncrawl.s3.amazonaws.com" to bypass CloudFront.
	CommonCrawlBaseURL string

	// RequestIntervalMS is the minimum number of milliseconds between HTTP
	// requests to data.commoncrawl.org. Shared across all download goroutines.
	// 0 disables pacing (not recommended). Default 200.
	// Set via COMMON_CRAWL_REQUEST_INTERVAL_MS.
	RequestIntervalMS int
}

// DefaultConfig returns the values the CLI tools use, with URLDumpBaseDir
// resolved from the current user's home directory. A caller that knows better
// (the worker reads them from its environment) should override.
func DefaultConfig() (Config, error) {
	base, err := defaultURLDumpBaseDir()
	if err != nil {
		return Config{}, err
	}

	return Config{
		URLDumpBaseDir:    base,
		WARCBaseDir:       "/var/warc/segments",
		ClusterIdxBaseDir: "/var/warc/indexes",
		SolrURL:           "http://localhost:8983",
		SolrCore:          "nutch",
		UserAgent:         DefaultUserAgent,
	}, nil
}

// ClusterIdxPath returns the cached cluster.idx path for a crawl.
func (c Config) ClusterIdxPath(crawl string) string {
	return filepath.Join(c.ClusterIdxBaseDir, crawl, "cluster.idx")
}

// CDXDir returns <URLDumpBaseDir>/<crawl>/<safe>/ for a crawl + host, the same
// layout the Python and Go CLI tools use.
func (c Config) CDXDir(crawl, host string) string {
	return filepath.Join(c.URLDumpBaseDir, crawl, DirSafeName(host))
}

// WARCDir returns <WARCBaseDir>/<host>/<crawl>/, where downloaded segments for
// one domain and crawl live.
func (c Config) WARCDir(crawl, host string) string {
	return filepath.Join(c.WARCBaseDir, host, crawl)
}

// WarcListPath returns the default warc-list.jsonl path for a crawl + host.
func (c Config) WarcListPath(crawl, host string) string {
	return filepath.Join(c.CDXDir(crawl, host), DefaultWarcListBasename)
}

// DefaultWarcListBasename is the filename BuildWARCList writes and
// DownloadSegments reads by default.
const DefaultWarcListBasename = "warc-list.jsonl"

// Segment is a single WARC segment descriptor. The JSON field names and order
// match what the CLI tools write, so warc-list.jsonl files are interchangeable
// between the two implementations.
type Segment struct {
	Filename  string `json:"filename"`
	Offset    int64  `json:"offset"`
	Length    int64  `json:"length"`
	URL       string `json:"url"`
	Timestamp string `json:"timestamp"`
}

// Progress is reported by the long-running stages so the worker can write
// counters back to common_crawl_job without knowing what a stage does.
type Progress struct {
	Stage string
	Done  int
	Total int
}

// ProgressFunc receives Progress updates. May be nil.
type ProgressFunc func(Progress)

func report(fn ProgressFunc, stage string, done, total int) {
	if fn != nil {
		fn(Progress{Stage: stage, Done: done, Total: total})
	}
}

// checkCancelled returns ctx.Err() if the context is done. Stages call this at
// natural checkpoints (between partitions, between segments, between batches)
// so a cancel takes effect promptly without abandoning a half-written file.
func checkCancelled(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// sleepCtx sleeps for d unless the context is cancelled first. Every backoff in
// this package uses it, so a cancel never has to wait out a 20-second retry
// delay.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// FormatDuration formats a duration as a human-readable string for log lines.
// FormatBytes formats a byte count as KB, MB or GB depending on magnitude.
func FormatBytes(n int64) string {
	switch {
	case n >= 1_000_000_000:
		return fmt.Sprintf("%.2f GB", float64(n)/1e9)
	case n >= 1_000_000:
		return fmt.Sprintf("%.2f MB", float64(n)/1e6)
	default:
		return fmt.Sprintf("%.0f KB", float64(n)/1e3)
	}
}

func FormatDuration(d time.Duration) string {
	d = d.Round(time.Millisecond)
	if d < time.Second {
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
	if d < time.Minute {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	s := int(d.Seconds()) % 60
	if h > 0 {
		return fmt.Sprintf("%dh%02dm%02ds", h, m, s)
	}
	return fmt.Sprintf("%dm%02ds", m, s)
}

// FormatInt formats an integer with thousands separators.
func FormatInt(n int) string { return commaInt(n) }

// commaInt formats an integer with thousands separators, for log lines.
func commaInt(n int) string {
	s := fmt.Sprintf("%d", n)
	neg := false
	if len(s) > 0 && s[0] == '-' {
		neg = true
		s = s[1:]
	}
	var out []byte
	for i, c := range []byte(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, c)
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}
