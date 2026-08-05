// cdx.go — Common Crawl CDX index access.
//
// Port of internal/ccutil/ccutil.go from the CLI tools, with the network calls
// taking a context so a queued job can be cancelled mid-retry. The retry policy
// is deliberately unchanged: 3 attempts, 10s then 20s, retrying only 503/504,
// failing immediately on anything else. Errors still end with a ready-to-paste
// curl command — that has repeatedly been the fastest way to tell a Common Crawl
// outage from a malformed query.
//
// A third-party CDX client (github.com/karust/gogetcrawl) was tried and dropped
// in the CLI tools: no collinfo.json caching, no backoff, and it hid the
// underlying HTTP status. Do not reintroduce one.
package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// CDXAPITemplate builds the per-crawl CDX endpoint.
const CDXAPITemplate = "https://index.commoncrawl.org/%s-index"

// DefaultUserAgent identifies us to Common Crawl's index server with a contact
// address rather than Go's anonymous default, so they can get in touch instead
// of silently rate-limiting us.
const DefaultUserAgent = "common-crawl-tools/1.0 (+scott@golby.com)"

// Retry policy for CDX calls. Unchanged from the CLI tools.
const (
	cdxRetryAttempts = 3
	cdxRetryDelay    = 10 * time.Second
	cdxTimeout       = 30 * time.Second
)

// CDXAPI returns the CDX API base URL for a crawl id.
func CDXAPI(crawl string) string { return fmt.Sprintf(CDXAPITemplate, crawl) }

// defaultURLDumpBaseDir returns ~/cc-url-lists. Only used by DefaultConfig — the
// collector supplies the path explicitly, because it runs as a service account
// whose $HOME is not necessarily where the CLI tools wrote.
func defaultURLDumpBaseDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("could not determine home directory: %w", err)
	}
	return filepath.Join(home, "cc-url-lists"), nil
}

// NormalizeToDomain turns a URL or bare hostname into a hostname only — no
// scheme, no port, no userinfo, no path, no leading www, lowercased.
//
// This must produce the same string as commonCrawlNormaliseDomain in
// web/admin/commoncrawl.go. The probe cache key is SHA-256 of
// "<crawl_id>|<host>", so if the two disagree by so much as a capital letter,
// Admin caches a probe under one key and looks it up under another — a cache
// that silently never hits.
//
// The path strip and the lowercasing matter for bare input like
// "Example.com/games": url.Parse returns no Host for that, so without them the
// "hostname" would carry the path and its original case.
func NormalizeToDomain(target string) string {
	host := strings.TrimSpace(target)
	if u, err := url.Parse(host); err == nil && u.Host != "" {
		host = u.Host
	}
	if idx := strings.LastIndex(host, "@"); idx != -1 {
		host = host[idx+1:]
	}
	if idx := strings.Index(host, ":"); idx != -1 {
		host = host[:idx]
	}
	if idx := strings.IndexAny(host, "/?#"); idx != -1 {
		host = host[:idx]
	}
	host = strings.ToLower(strings.TrimSpace(host))
	host = strings.TrimPrefix(host, "www.")
	return strings.Trim(host, ".")
}

// DirSafeName reproduces the directory-naming scheme the Python and Go CLI
// tools share: "<host>/*" with "/" replaced by "_" and "*" by "STAR". Keeping
// it identical is what lets both implementations read each other's CDX dumps.
func DirSafeName(host string) string {
	return strings.NewReplacer("/", "_", "*", "STAR").Replace(host + "/*")
}

// cdxGet fetches a CDX URL with the standard retry policy.
//
// Only 503 and 504 are retried. Any other non-200, and any connection-level
// error, fails immediately — retrying a 400 just delays the real message.
func cdxGet(ctx context.Context, cfg Config, lg Logger, stage, rawURL string, timeout time.Duration) ([]byte, error) {
	if timeout <= 0 {
		timeout = cdxTimeout
	}
	client := &http.Client{Timeout: timeout}
	ua := cfg.UserAgent
	if ua == "" {
		ua = DefaultUserAgent
	}

	var lastErr error
	for attempt := 0; attempt < cdxRetryAttempts; attempt++ {
		if attempt > 0 {
			delay := cdxRetryDelay * time.Duration(attempt)
			// This is the message that stops a two-minute wait looking like a
			// hang in the Admin panel. Keep it user-legible.
			logf(lg, LevelWarn, stage,
				"Common Crawl index: %v — retrying in %s (attempt %d of %d)",
				lastErr, delay, attempt+1, cdxRetryAttempts)
			if err := sleepCtx(ctx, delay); err != nil {
				return nil, err
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return nil, curlErr(rawURL, fmt.Errorf("building request: %w", err))
		}
		req.Header.Set("User-Agent", ua)

		resp, err := client.Do(req)
		if err != nil {
			// A cancelled job must not look like a Common Crawl failure.
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = fmt.Errorf("connection error: %v", err)
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = fmt.Errorf("error reading response body: %v", readErr)
			continue
		}

		if resp.StatusCode == http.StatusOK {
			return body, nil
		}

		msg := fmt.Sprintf("HTTP %d %s", resp.StatusCode, http.StatusText(resp.StatusCode))
		if len(body) > 0 {
			snippet := body
			if len(snippet) > 400 {
				snippet = snippet[:400]
			}
			msg += fmt.Sprintf("\n    Response: %s", strings.TrimSpace(string(snippet)))
		}
		lastErr = fmt.Errorf("%s", msg)

		if resp.StatusCode != http.StatusServiceUnavailable && resp.StatusCode != http.StatusGatewayTimeout {
			break
		}
	}

	return nil, curlErr(rawURL, lastErr)
}

func curlErr(rawURL string, err error) error {
	return fmt.Errorf("%v\n  curl command to hand-test:\n  curl -v '%s'", err, rawURL)
}

// ---------------------------------------------------------------------------
// Crawl list (collinfo.json)
// ---------------------------------------------------------------------------

const (
	collinfoURL          = "https://index.commoncrawl.org/collinfo.json"
	collinfoMaxAge       = 30 * 24 * time.Hour
	collinfoFetchTimeout = 30 * time.Second
)

type collinfoEntry struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	To   string `json:"to"`
}

// LatestCrawlID returns the newest Common Crawl id, e.g. "CC-MAIN-2026-30",
// using a cached collinfo.json under the URL dump directory if it is less than
// 30 days old. On a warm cache this makes no network call at all, which is why
// a cached probe can be answered without ever touching Common Crawl.
func LatestCrawlID(ctx context.Context, cfg Config, lg Logger) (string, error) {
	data, err := getCollinfo(ctx, cfg, lg)
	if err != nil {
		return "", err
	}

	var entries []collinfoEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return "", fmt.Errorf("parsing collinfo.json: %w", err)
	}
	if len(entries) == 0 {
		return "", fmt.Errorf("collinfo.json returned no crawls")
	}

	latest := entries[0]
	for _, e := range entries[1:] {
		if e.To > latest.To {
			latest = e
		}
	}
	return latest.ID, nil
}

// CrawlIDs returns every known crawl id, newest first. The Admin UI uses it to
// offer a crawl other than the latest.
func CrawlIDs(ctx context.Context, cfg Config, lg Logger) ([]string, error) {
	data, err := getCollinfo(ctx, cfg, lg)
	if err != nil {
		return nil, err
	}
	var entries []collinfoEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, fmt.Errorf("parsing collinfo.json: %w", err)
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.ID != "" {
			out = append(out, e.ID)
		}
	}
	return out, nil
}

func collinfoCachePath(cfg Config) string {
	return filepath.Join(cfg.URLDumpBaseDir, "collinfo.json")
}

func getCollinfo(ctx context.Context, cfg Config, lg Logger) ([]byte, error) {
	cachePath := collinfoCachePath(cfg)

	if info, err := os.Stat(cachePath); err == nil && info.Size() > 0 {
		if time.Since(info.ModTime()) < collinfoMaxAge {
			if data, err := os.ReadFile(cachePath); err == nil {
				return data, nil
			}
		}
	}

	logf(lg, LevelInfo, StageProbe, "fetching the Common Crawl release list (cache miss or expired)")

	fetchCtx, cancel := context.WithTimeout(ctx, collinfoFetchTimeout)
	defer cancel()

	data, err := cdxGet(fetchCtx, cfg, lg, StageProbe, collinfoURL, collinfoFetchTimeout)
	if err != nil {
		return nil, fmt.Errorf("fetching %s:\n  %w", collinfoURL, err)
	}

	// Cache write failures are not fatal — the data is in hand either way.
	if err := os.MkdirAll(cfg.URLDumpBaseDir, 0o755); err == nil {
		tmp := cachePath + ".new"
		if err := os.WriteFile(tmp, data, 0o644); err == nil {
			_ = os.Rename(tmp, cachePath)
		}
	}

	return data, nil
}
