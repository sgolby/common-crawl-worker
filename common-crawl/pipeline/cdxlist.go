// cdxlist.go — export the full CDX listing for a domain.
//
// Port of cmd/new-url-list-for-domain, NOT of the older cmd/url-list-for-domain.
// The difference matters: this never touches index.commoncrawl.org, the endpoint
// that has repeatedly been slow or 503ing. Everything here comes from
// data.commoncrawl.org instead:
//
//  1. Download and cache cluster.idx for the crawl (~250MB, immutable once the
//     crawl is published) — one line per 3000-record block, giving the SURT key
//     of the block's first record, its cdx-NNNNN.gz file, byte offset and length.
//  2. Scan it for blocks whose key falls in the domain's SURT range, plus the
//     one block immediately before that range: records at the start of the range
//     live in the tail of the preceding block. cluster.idx is sorted, so this is
//     a single linear pass with an early exit.
//  3. Range-fetch each block. Each is an independently terminated gzip stream,
//     so it decompresses standalone.
//  4. Filter to the SURT bounds (discarding the straddle from step 2), keep
//     status=200 and mime=text/html, and write the survivors.
//
// The output is byte-identical in content to what the API-based tool produced:
// page-NNNNN.jsonl in the same directory, so warclist.go and everything
// downstream is unaffected.
//
// Deliberately sequential rather than parallel. The blocks are independent and
// could be fetched concurrently, but this stays gentle on Common Crawl's
// servers — the same reasoning as the download stage.
package pipeline

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	// clusterIdxTimeout covers a ~250MB download.
	clusterIdxTimeout = 5 * time.Minute
	blockFetchTimeout = 60 * time.Second

	// Conservative retry, matching the download stage against this same
	// endpoint: 2 attempts, fixed 5s apart.
	blockMaxRetries = 2
	blockRetryDelay = 5 * time.Second

	// blocksPerPageFile groups blocks into page-NNNNN.jsonl files, keeping the
	// output shape the downstream tools expect.
	blocksPerPageFile = 5

	// Abort the listing once this many blocks have come back 403/429 (rate
	// limited) or 5xx. Those codes mean data.commoncrawl.org is blocking or
	// struggling — every remaining block would fail the same way, and it looks
	// identical to "this domain has no blocks in the crawl" unless we stop and
	// say so. A domain that is genuinely absent never reaches this path: it
	// simply has no blocks in its SURT range (handled above, before fetching
	// starts) rather than blocks that fail to fetch.
	maxCDXRateLimitErrors = 3
)

// cdxBlockHTTPError carries the HTTP status code from a failed block fetch so
// the caller can tell a rate-limit/server error apart from a bad range or a
// missing index file.
type cdxBlockHTTPError struct {
	code int
}

func (e *cdxBlockHTTPError) Error() string {
	return fmt.Sprintf("unexpected HTTP status %d", e.code)
}

const commonCrawlDataURL = "https://data.commoncrawl.org"

// clusterBlock is one line of cluster.idx: the SURT key of the block's first
// record, and where the block lives.
type clusterBlock struct {
	key    string
	file   string
	offset int64
	length int64
}

// ListCDX writes the CDX listing for host in crawl as page-NNNNN.jsonl files,
// returning the number of records listed.
//
// A block that fails to fetch or parse is logged and skipped rather than
// failing the whole job — a partial listing is still useful, and losing fifty
// good blocks to one bad one is not a trade worth making.
func ListCDX(ctx context.Context, cfg Config, lg Logger, crawl, target string, onProgress ProgressFunc) (int, error) {
	host := NormalizeToDomain(target)
	if host == "" {
		return 0, fmt.Errorf("could not extract a hostname from %q", target)
	}
	if crawl == "" {
		// cluster.idx is cached per crawl, so there is no "latest" shortcut here.
		return 0, fmt.Errorf("listing requires an explicit crawl id")
	}

	lo, hi := surtBounds(host)
	base := fmt.Sprintf("%s/cc-index/collections/%s/indexes", commonCrawlDataURL, crawl)

	outDir := cfg.CDXDir(crawl, host)
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return 0, fmt.Errorf("creating %s: %w", outDir, err)
	}

	logf(lg, LevelInfo, StageCDXList, "listing %s in %s (SURT range %s to %s)", host, crawl, lo, hi)

	clusterPath, err := ensureClusterIdx(ctx, cfg, lg, crawl, base)
	if err != nil {
		return 0, err
	}

	blocks, _, err := selectBlocks(clusterPath, lo, hi)
	if err != nil {
		return 0, fmt.Errorf("scanning the block index: %w", err)
	}
	if len(blocks) == 0 {
		logf(lg, LevelWarn, StageCDXList, "no index blocks cover %s in %s", host, crawl)
		return 0, nil
	}

	logf(lg, LevelInfo, StageCDXList, "%d index block(s) to fetch", len(blocks))
	report(onProgress, StageCDXList, 0, len(blocks))

	// Page files are opened truncating on their first write of this run and
	// appended to afterwards. Without that, re-running a listing would double
	// every record rather than replace it.
	truncated := make(map[string]bool)

	total := 0
	failed := 0
	rateLimitErrs := 0

	for i, b := range blocks {
		if err := checkCancelled(ctx); err != nil {
			return total, err
		}

		data, err := rangeFetch(ctx, cfg, base+"/"+b.file, b.offset, b.length)
		if err != nil {
			if ctx.Err() != nil {
				return total, ctx.Err()
			}
			failed++
			logf(lg, LevelWarn, StageCDXList, "block %d of %d (%s) failed: %v",
				i+1, len(blocks), b.file, err)

			var herr *cdxBlockHTTPError
			if errors.As(err, &herr) && (herr.code == http.StatusTooManyRequests || herr.code == http.StatusForbidden || herr.code >= 500) {
				rateLimitErrs++
				if rateLimitErrs >= maxCDXRateLimitErrors {
					return total, fmt.Errorf("aborting after %d block(s) came back %d - data.commoncrawl.org is blocking or unavailable, not confirming %s is absent from %s: %w",
						rateLimitErrs, herr.code, host, crawl, ErrRateLimited)
				}
			}
			continue
		}

		records, rawCount, unparsable, err := filterBlock(data, lo, hi)
		if err != nil {
			failed++
			logf(lg, LevelWarn, StageCDXList, "block %d of %d (%s) could not be read: %v",
				i+1, len(blocks), b.file, err)
			continue
		}
		if unparsable > 0 {
			logf(lg, LevelWarn, StageCDXList, "block %d of %d: %d of %d lines were not valid CDXJ",
				i+1, len(blocks), unparsable, rawCount)
		}

		report(onProgress, StageCDXList, i+1, len(blocks))

		if len(records) == 0 {
			continue
		}

		pagePath := filepath.Join(outDir, fmt.Sprintf("page-%05d.jsonl.bz2", i/blocksPerPageFile))
		if err := appendLinesBz(pagePath, records, !truncated[pagePath]); err != nil {
			failed++
			logf(lg, LevelWarn, StageCDXList, "could not write %s: %v", pagePath, err)
			continue
		}
		truncated[pagePath] = true

		total += len(records)
	}

	if failed > 0 {
		logf(lg, LevelWarn, StageCDXList, "%d of %d block(s) failed and were skipped", failed, len(blocks))
	}
	logf(lg, LevelInfo, StageCDXList, "listed %s record(s) to %s", commaInt(total), outDir)

	return total, nil
}

// surtBounds computes the SURT key range covering a domain and its subdomains:
// the labels reversed and comma-joined, e.g. "science.nasa.gov" becomes
// "gov,nasa,science". The bounds rely on SURT ordering, where
// ')' (0x29) < ',' (0x2C) < '-' (0x2D) — so ")" opens the range at the domain
// itself and "-" closes it past every subdomain.
func surtBounds(host string) (lo, hi string) {
	labels := strings.Split(host, ".")
	rev := make([]string, len(labels))
	for i, l := range labels {
		rev[len(labels)-1-i] = l
	}
	surt := strings.Join(rev, ",")
	return surt + ")", surt + "-"
}

// EnsureClusterIdx is the exported entry point for tools that only need the
// cluster.idx cached (e.g. fetch-cluster-idx). Internal pipeline code calls
// ensureClusterIdx directly.
func EnsureClusterIdx(ctx context.Context, cfg Config, lg Logger, crawl, base string) (string, error) {
	return ensureClusterIdx(ctx, cfg, lg, crawl, base)
}

// ensureClusterIdx downloads cluster.idx for a crawl unless it is already
// cached. A published crawl never changes, so there is no expiry.
func ensureClusterIdx(ctx context.Context, cfg Config, lg Logger, crawl, base string) (string, error) {
	path := cfg.ClusterIdxPath(crawl)

	if info, err := os.Stat(path); err == nil && info.Size() > 0 {
		logf(lg, LevelDebug, StageCDXList, "using the cached block index at %s", path)
		return path, nil
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", fmt.Errorf("creating %s: %w", filepath.Dir(path), err)
	}

	// Worth announcing: this is a few hundred megabytes and the job will sit
	// here for a while the first time a crawl is used.
	logf(lg, LevelInfo, StageCDXList,
		"fetching the block index for %s — around 250MB, once per crawl, cached at %s",
		crawl, path)

	data, err := cdxGet(ctx, cfg, lg, StageCDXList, base+"/cluster.idx", clusterIdxTimeout)
	if err != nil {
		return "", fmt.Errorf("fetching the block index: %w", err)
	}

	tmp := path + ".new"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return "", fmt.Errorf("writing the block index: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", fmt.Errorf("saving the block index: %w", err)
	}

	logf(lg, LevelInfo, StageCDXList, "block index cached (%s bytes)", commaInt(len(data)))
	return path, nil
}

// selectBlocksScan walks the sorted cluster.idx once, collecting every block in
// [lo, hi) plus the last block below lo.
//
// That preceding block matters: cluster.idx records the key of each block's
// FIRST record, so the earliest records for a domain usually sit in the tail of
// the block before the range starts. Its extra records are discarded later by
// filterBlock.
// selectBlocksScan walks the sorted cluster.idx once, collecting every block in
// [lo, hi) plus the last block below lo (the straddle block whose tail may
// contain the domain's earliest records). It also returns inRange: the count
// of blocks whose start key actually falls within [lo, hi). A result with
// inRange == 0 means only the straddle block was found — the domain is either
// absent from the crawl or has so few pages that none start a block of their
// own; callers that care about "truly present" should check inRange > 0.
func selectBlocksScan(path, lo, hi string) (blocks []clusterBlock, inRange int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()

	var prev *clusterBlock
	prevEmitted := true

	parse := func(fields []string) clusterBlock {
		offset, _ := strconv.ParseInt(fields[2], 10, 64)
		length, _ := strconv.ParseInt(fields[3], 10, 64)
		return clusterBlock{key: fields[0], file: fields[1], offset: offset, length: length}
	}

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) < 4 {
			continue
		}
		key := fields[0]

		switch {
		case key < lo:
			b := parse(fields)
			prev = &b
			prevEmitted = false

		case key < hi:
			if !prevEmitted && prev != nil {
				blocks = append(blocks, *prev)
				prevEmitted = true
			}
			blocks = append(blocks, parse(fields))
			inRange++

		default:
			// Past the range. cluster.idx is sorted, so nothing further can match.
			if !prevEmitted && prev != nil {
				blocks = append(blocks, *prev)
			}
			return blocks, inRange, sc.Err()
		}
	}
	if err := sc.Err(); err != nil {
		return nil, 0, err
	}

	if !prevEmitted && prev != nil {
		blocks = append(blocks, *prev)
	}
	return blocks, inRange, nil
}

// rangeFetch pulls one block by byte range.
func rangeFetch(ctx context.Context, cfg Config, url string, offset, length int64) ([]byte, error) {
	byteEnd := offset + length - 1
	client := &http.Client{Timeout: blockFetchTimeout}
	ua := cfg.UserAgent
	if ua == "" {
		ua = DefaultUserAgent
	}

	var lastErr error
	for attempt := 0; attempt < blockMaxRetries; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, blockRetryDelay); err != nil {
				return nil, err
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, byteEnd))
		req.Header.Set("User-Agent", ua)

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			resp.Body.Close()
			// A 4xx here is a bad range or a missing index file; retrying will
			// not fix either. 403/429 is the exception — that is rate limiting,
			// not a bad request, so the caller needs the code to tell them apart.
			lastErr = &cdxBlockHTTPError{code: resp.StatusCode}
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				break
			}
			continue
		}

		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			continue
		}
		return data, nil
	}

	return nil, fmt.Errorf("failed after %d attempt(s): %w", blockMaxRetries, lastErr)
}

// filterBlock decompresses one block and keeps the records inside [lo, hi) with
// status 200 and an HTML, RSS or Atom mime type.
//
// Each line is CDXJ — "<urlkey> <timestamp> {json}" — not a bare JSON object.
// That is only true of index.commoncrawl.org's output=json responses, which
// this file deliberately avoids. The JSON object carries neither urlkey nor
// timestamp; both live only in the space-separated prefix, so they are split
// off and injected into the record here. warclist.go needs the timestamp, and
// the urlkey is what the range filter tests.
func filterBlock(gzData []byte, lo, hi string) (out [][]byte, rawCount, unparsable int, err error) {
	gz, err := gzip.NewReader(bytes.NewReader(gzData))
	if err != nil {
		return nil, 0, 0, err
	}
	defer gz.Close()

	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		rawCount++

		jsonStart := bytes.IndexByte(line, '{')
		if jsonStart == -1 {
			unparsable++
			continue
		}
		prefix := strings.Fields(string(line[:jsonStart]))
		if len(prefix) < 2 {
			unparsable++
			continue
		}
		urlkey, timestamp := prefix[0], prefix[1]

		var rec map[string]any
		if err := json.Unmarshal(line[jsonStart:], &rec); err != nil {
			unparsable++
			continue
		}
		rec["urlkey"] = urlkey
		rec["timestamp"] = timestamp

		// Discard the straddle records from the block before the range.
		if urlkey < lo || urlkey >= hi {
			continue
		}

		status, _ := rec["status"].(string)
		mime, _ := rec["mime"].(string)
		if status != "200" || !(mime == "text/html" || isFeedContentType(mime)) {
			continue
		}

		compact, err := json.Marshal(rec)
		if err != nil {
			continue
		}
		out = append(out, compact)
	}
	return out, rawCount, unparsable, sc.Err()
}

// CountCDXRecords totals the lines across the saved page-*.jsonl(.bz2) files
// for a crawl + host, reporting what is already on disk without re-listing.
func CountCDXRecords(cfg Config, crawl, host string) (int, error) {
	matches, err := globJSONL(filepath.Join(cfg.CDXDir(crawl, host), "page-*.jsonl"))
	if err != nil {
		return 0, err
	}
	total := 0
	for _, path := range matches {
		n, err := countLines(path)
		if err != nil {
			continue
		}
		total += n
	}
	return total, nil
}

func countLines(plainPath string) (int, error) {
	f, err := openJSONL(plainPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	count := 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 10*1024*1024)
	for sc.Scan() {
		count++
	}
	return count, sc.Err()
}
