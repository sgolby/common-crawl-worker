// singleurl.go — collect one exact URL from Common Crawl, not a whole domain.
//
// Uses the same cluster.idx + Range-fetch approach as cdxlist.go
// (data.commoncrawl.org), NOT the index.commoncrawl.org CDX API that the
// old implementation used. That API has repeatedly returned 502/504 errors;
// the block-based approach reads the same immutable data files as the domain
// pipeline and needs no unreliable search endpoint.
//
// Follows CDX-recorded redirects up to maxSingleURLRedirects hops — a
// large-site apex root often 30x-redirects and Common Crawl's CDX records
// carry the resolved target in each redirect record's "redirect" field, so
// the live site never needs to be contacted.
package pipeline

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

const (
	maxSingleURLRedirects = 8

	// Politeness delay between non-cached block fetches. A single-URL lookup
	// rarely touches more than 3 blocks, so this adds under 500ms in practice.
	// Added after the standalone script was rate-limited by Common Crawl's CDN
	// with zero-delay retries (2026-08-10 incident).
	singleURLBlockPacingDelay = 150 * time.Millisecond

	// Circuit breaker: abort after this many consecutive block-fetch failures
	// rather than burning through every remaining block against a CDN that is
	// already blocking us.
	singleURLMaxConsecFailures = 3
)

var singleURLRedirectStatus = map[string]bool{
	"301": true, "302": true, "303": true, "307": true, "308": true,
}

// wwwNumRe strips a leading "www", "www1", "www2", … label — mirrors
// Common Crawl's own SURT canonicalization, which collapses www+digits
// (e.g. www2.ucsc.edu has urlkey "edu,ucsc)/", same as the bare apex).
var wwwNumRe = regexp.MustCompile(`(?i)^www\d*\.`)

// normalizeSingleURL gives a comparable form of a URL for matching CDX
// records' "url" field: lowercase, www+digits stripped, trailing slash on
// bare paths collapsed (root "/" kept). Getting this wrong causes a miss,
// never a wrong match — the SURT range filter already bounds candidates.
func normalizeSingleURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return strings.ToLower(strings.TrimSuffix(raw, "/"))
	}
	host := strings.ToLower(wwwNumRe.ReplaceAllString(u.Host, ""))
	path := u.Path
	if path == "" {
		path = "/"
	} else if path != "/" {
		path = strings.TrimSuffix(path, "/")
	}
	result := host + path
	if u.RawQuery != "" {
		result += "?" + u.RawQuery
	}
	return strings.ToLower(result)
}

// singleURLMatch is one CDX record found while scanning for a URL.
type singleURLMatch struct {
	filename  string
	offset    int64
	length    int64
	recURL    string
	timestamp string
	status    string
	mime      string
	redirect  string
}

func (m *singleURLMatch) isUsefulRedirect(wantURL string) bool {
	return m != nil && singleURLRedirectStatus[m.status] && m.redirect != "" &&
		normalizeSingleURL(m.redirect) != wantURL
}

// ListCDXForURL finds the most recent HTML/200 capture of rawURL in crawl
// and returns it as a Segment ready for DownloadOneSegment.
//
// Uses cluster.idx + Range-fetch from data.commoncrawl.org — the same
// approach as ListCDX. Does NOT call index.commoncrawl.org.
func ListCDXForURL(ctx context.Context, cfg Config, lg Logger, crawl, rawURL string) (Segment, error) {
	if crawl == "" {
		return Segment{}, fmt.Errorf("listing requires an explicit crawl id")
	}

	originalHost := NormalizeToDomain(rawURL)
	if originalHost == "" {
		return Segment{}, fmt.Errorf("could not extract a hostname from %q", rawURL)
	}

	base := fmt.Sprintf("%s/cc-index/collections/%s/indexes", commonCrawlDataURL, crawl)

	clusterPath, err := ensureClusterIdx(ctx, cfg, lg, crawl, base)
	if err != nil {
		return Segment{}, err
	}

	current := rawURL
	visited := make(map[string]bool)

	for hop := 0; ; hop++ {
		if hop > maxSingleURLRedirects {
			return Segment{}, fmt.Errorf("too many CDX-recorded redirects (>%d) resolving %s",
				maxSingleURLRedirects, rawURL)
		}
		if err := checkCancelled(ctx); err != nil {
			return Segment{}, err
		}

		wantURL := normalizeSingleURL(current)
		if visited[wantURL] {
			return Segment{}, fmt.Errorf("redirect loop detected resolving %s (revisited %s)", rawURL, current)
		}
		visited[wantURL] = true

		host := NormalizeToDomain(current)
		if host == "" {
			return Segment{}, fmt.Errorf("could not extract hostname from redirect target %q", current)
		}
		lo, hi := surtBounds(host)

		blocks, _, err := selectBlocks(clusterPath, lo, hi)
		if err != nil {
			return Segment{}, fmt.Errorf("scanning the block index for %s: %w", host, err)
		}
		if len(blocks) == 0 {
			if hop == 0 {
				return Segment{}, fmt.Errorf("%s has no CDX blocks in %s", host, crawl)
			}
			return Segment{}, fmt.Errorf("redirect target %s has no CDX blocks in %s", current, crawl)
		}

		if hop == 0 {
			logf(lg, LevelInfo, StageCDXList, "looking up %s in %s (%d block(s) to scan)", rawURL, crawl, len(blocks))
		} else {
			logf(lg, LevelInfo, StageCDXList, "hop %d: following redirect to %s (%d block(s))", hop, current, len(blocks))
		}

		match, err := scanBlocksForSingleURL(ctx, cfg, lg, base, blocks, lo, hi, wantURL)
		if err != nil {
			return Segment{}, err
		}
		if match == nil {
			if hop == 0 {
				return Segment{}, fmt.Errorf("%s has no HTML/200 capture in %s", rawURL, crawl)
			}
			return Segment{}, fmt.Errorf("redirect target %s has no HTML/200 capture in %s", current, crawl)
		}

		if match.status == "200" {
			logf(lg, LevelInfo, StageCDXList, "found %s captured %s (%s, offset %d, length %d)",
				match.recURL, match.timestamp, match.filename, match.offset, match.length)
			return Segment{
				Filename:  match.filename,
				Offset:    match.offset,
				Length:    match.length,
				URL:       match.recURL,
				Timestamp: match.timestamp,
			}, nil
		}

		if singleURLRedirectStatus[match.status] && match.redirect != "" {
			logf(lg, LevelInfo, StageCDXList, "hop %d: redirect (%s) %s -> %s",
				hop, match.status, current, match.redirect)
			current = match.redirect
			continue
		}

		return Segment{}, fmt.Errorf("%s: CDX record found but status=%s mime=%s with no usable redirect",
			current, match.status, match.mime)
	}
}

// scanBlocksForSingleURL fetches each block and returns the best CDX record
// matching wantURL. A status:200 text/html record wins immediately and stops
// the scan. Otherwise the best redirect candidate found so far is kept.
func scanBlocksForSingleURL(ctx context.Context, cfg Config, lg Logger, base string,
	blocks []clusterBlock, lo, hi, wantURL string) (*singleURLMatch, error) {

	var best *singleURLMatch
	consecutive := 0

	for i, b := range blocks {
		if err := checkCancelled(ctx); err != nil {
			return nil, err
		}

		data, err := rangeFetch(ctx, cfg, base+"/"+b.file, b.offset, b.length)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			consecutive++
			logf(lg, LevelWarn, StageCDXList, "block %d of %d failed: %v", i+1, len(blocks), err)
			if consecutive >= singleURLMaxConsecFailures {
				return nil, fmt.Errorf("aborting: %d consecutive block-fetch failures (likely rate-limited by Common Crawl CDN): %w",
					singleURLMaxConsecFailures, ErrRateLimited)
			}
			continue
		}
		consecutive = 0

		if i < len(blocks)-1 {
			if err := sleepCtx(ctx, singleURLBlockPacingDelay); err != nil {
				return nil, err
			}
		}

		rec, err := findExactMatchInBlock(data, lo, hi, wantURL)
		if err != nil {
			logf(lg, LevelWarn, StageCDXList, "block %d of %d could not be read: %v", i+1, len(blocks), err)
			continue
		}
		if rec == nil {
			continue
		}
		if rec.status == "200" && strings.Contains(strings.ToLower(rec.mime), "text/html") {
			return rec, nil
		}
		if best == nil || (!best.isUsefulRedirect(wantURL) && rec.isUsefulRedirect(wantURL)) {
			best = rec
		}
	}
	return best, nil
}

// findExactMatchInBlock decompresses one gzip block and returns the best
// record whose normalized "url" matches wantURL, or nil if none match.
func findExactMatchInBlock(gzData []byte, lo, hi, wantURL string) (*singleURLMatch, error) {
	gz, err := gzip.NewReader(bytes.NewReader(gzData))
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	var best *singleURLMatch

	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		jsonStart := bytes.IndexByte(line, '{')
		if jsonStart == -1 {
			continue
		}
		prefix := strings.Fields(string(line[:jsonStart]))
		if len(prefix) < 2 {
			continue
		}
		urlkey, timestamp := prefix[0], prefix[1]

		if urlkey < lo || urlkey >= hi {
			continue
		}

		var rec map[string]any
		if err := json.Unmarshal(line[jsonStart:], &rec); err != nil {
			continue
		}

		recURL, _ := rec["url"].(string)
		if normalizeSingleURL(recURL) != wantURL {
			continue
		}

		status, _ := rec["status"].(string)
		mime, _ := rec["mime"].(string)
		redirect, _ := rec["redirect"].(string)
		filename, _ := rec["filename"].(string)

		offset, ok1 := toInt64(rec["offset"])
		length, ok2 := toInt64(rec["length"])
		if !ok1 || !ok2 || filename == "" {
			continue
		}

		m := &singleURLMatch{
			filename:  filename,
			offset:    offset,
			length:    length,
			recURL:    recURL,
			timestamp: timestamp,
			status:    status,
			mime:      mime,
			redirect:  redirect,
		}

		if m.status == "200" && strings.Contains(strings.ToLower(m.mime), "text/html") {
			return m, nil
		}
		if best == nil || (!best.isUsefulRedirect(wantURL) && m.isUsefulRedirect(wantURL)) {
			best = m
		}
	}
	return best, sc.Err()
}

// ---------------------------------------------------------------------------
// DownloadOneSegment and IngestOneSegment — unchanged from original
// ---------------------------------------------------------------------------

// DownloadOneSegment fetches a single WARC segment into
// <WARCBaseDir>/<host>/<crawl>/, reusing the domain pipeline's Range-download
// logic. Returns the local file path.
func DownloadOneSegment(ctx context.Context, cfg Config, lg Logger, crawl, host string, seg Segment) (string, error) {
	outDir := cfg.WARCDir(crawl, host)
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", fmt.Errorf("creating %s: %w", outDir, err)
	}

	outPath, err := segmentOutputPath(outDir, seg)
	if err != nil {
		return "", err
	}

	if isCompleteSegment(outPath, seg.Length) {
		logf(lg, LevelInfo, StageDownload, "segment already downloaded at %s", outPath)
		return outPath, nil
	}

	logf(lg, LevelInfo, StageDownload, "downloading %s", seg.Filename)
	client := &http.Client{Timeout: downloadTimeout}
	rj := rangeJob{
		filename: seg.Filename,
		start:    seg.Offset,
		end:      seg.Offset + seg.Length - 1,
		segments: []Segment{seg},
	}
	_, _, err = downloadRangeJob(ctx, client, cfg, rj, outDir)
	if err != nil {
		return "", err
	}
	return outPath, nil
}

// IngestOneSegment extracts and indexes the single downloaded page at path.
// opts.Topic set wins outright; otherwise opts.Resolver must be supplied.
func IngestOneSegment(ctx context.Context, cfg Config, lg Logger, path string, opts IngestOptions) error {
	if opts.Topic == "" && opts.Resolver == nil {
		return fmt.Errorf("no topic supplied and no topic resolver available")
	}
	if err := SolrPreflight(ctx, cfg); err != nil {
		return err
	}

	targetURL, htmlBytes, _, warcDate, lastMod, ok, err := extractHTMLFromWARCSegment(path)
	if err != nil {
		return fmt.Errorf("reading %s: %w", path, err)
	}
	if !ok {
		return fmt.Errorf("downloaded capture is not an HTML response")
	}

	title, content := extractTitleAndText(htmlBytes, maxHTMLBytes)
	if title == "" && content == "" {
		return fmt.Errorf("no extractable title or text in the page")
	}
	htmlStr := string(htmlBytes)
	description := extractMetaDescription(htmlStr)
	keywords := extractMetaKeywords(htmlStr)
	outlinks := extractOutlinks(htmlStr, targetURL)
	lang := detectLanguage(content)
	tld := extractTLD(targetURL)
	summary := Summarize(content)

	topic := opts.Topic
	if topic == "" {
		topic, err = opts.Resolver.Resolve(ctx, lg, targetURL)
		if err != nil {
			return err
		}
	}

	doc := buildSolrDoc(targetURL, title, description, keywords, content, summary, topic, lang, tld, opts.Subcollection, warcDate, lastMod, outlinks, opts.ComputeDigest, opts.Boost)
	commitWithin := opts.CommitWithinMs
	if commitWithin <= 0 {
		commitWithin = defaultCommitWithinMs
	}
	if err := PostDocs(ctx, cfg, lg, []SolrDoc{doc}, commitWithin); err != nil {
		return err
	}

	logf(lg, LevelInfo, StageIngest, "indexed %s (topic: %s)", targetURL, topic)
	return nil
}
