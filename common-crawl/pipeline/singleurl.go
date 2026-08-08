// singleurl.go — collect one exact URL from Common Crawl, not a whole domain.
//
// The domain pipeline (cdxlist.go, warclist.go, download.go) downloads and
// scans cluster.idx to build a full segment list for a host — worthwhile
// amortised over thousands of pages, wasteful for one. A single URL is instead
// looked up directly against the CDX API (index.commoncrawl.org), which can
// answer "where is this exact capture" in one request, then the same
// Range-download and WARC-extraction code the domain pipeline uses is reused
// for that one segment.
package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// cdxRecord is one line of the CDX API's output=json response for a single-URL
// lookup (not the CDXJ block format cdxlist.go reads from data.commoncrawl.org
// — this is the plain index.commoncrawl.org JSON-lines shape).
type cdxRecord struct {
	URL       string `json:"url"`
	Timestamp string `json:"timestamp"`
	Status    string `json:"status"`
	MIME      string `json:"mime"`
	Filename  string `json:"filename"`
	Offset    any    `json:"offset"`
	Length    any    `json:"length"`
}

// cdxSingleURLLimit caps how many captures of one URL are considered when
// picking the most recent HTML/200 one — a page re-crawled many times within
// one Common Crawl release rarely needs more than a handful checked.
const cdxSingleURLLimit = 20

// ListCDXForURL finds the most recent HTML/200 capture of rawURL in crawl and
// returns it as a Segment ready for DownloadOneSegment.
func ListCDXForURL(ctx context.Context, cfg Config, lg Logger, crawl, rawURL string) (Segment, error) {
	if crawl == "" {
		return Segment{}, fmt.Errorf("listing requires an explicit crawl id")
	}

	q := fmt.Sprintf("%s?url=%s&output=json&limit=%d",
		CDXAPI(crawl), url.QueryEscape(rawURL), cdxSingleURLLimit)

	logf(lg, LevelInfo, StageCDXList, "looking up %s in %s", rawURL, crawl)

	data, err := cdxGet(ctx, cfg, lg, StageCDXList, q, 0)
	if err != nil {
		return Segment{}, fmt.Errorf("querying the Common Crawl index for %s: %w", rawURL, err)
	}

	var best cdxRecord
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec cdxRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Status != "200" || !strings.Contains(strings.ToLower(rec.MIME), "text/html") {
			continue
		}
		// Records come back oldest first; keep the last (most recent) match.
		if rec.Timestamp >= best.Timestamp {
			best = rec
		}
	}
	if err := sc.Err(); err != nil {
		return Segment{}, fmt.Errorf("reading the index response for %s: %w", rawURL, err)
	}

	if best.Filename == "" {
		return Segment{}, fmt.Errorf("%s has no HTML/200 capture in %s", rawURL, crawl)
	}

	offset, ok1 := toInt64(best.Offset)
	length, ok2 := toInt64(best.Length)
	if !ok1 || !ok2 {
		return Segment{}, fmt.Errorf("%s: the index returned an unreadable offset/length", rawURL)
	}

	logf(lg, LevelInfo, StageCDXList, "found %s captured %s (%s, offset %d, length %d)",
		rawURL, best.Timestamp, best.Filename, offset, length)

	return Segment{
		Filename:  best.Filename,
		Offset:    offset,
		Length:    length,
		URL:       best.URL,
		Timestamp: best.Timestamp,
	}, nil
}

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
	if err := downloadSegment(ctx, client, cfg, seg, outPath); err != nil {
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

	targetURL, htmlBytes, _, ok, err := extractHTMLFromWARCSegment(path)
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

	topic := opts.Topic
	if topic == "" {
		topic, err = opts.Resolver.Resolve(ctx, lg, targetURL)
		if err != nil {
			return err
		}
	}

	doc := buildSolrDoc(targetURL, title, content, topic, opts.ComputeDigest, opts.Boost)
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
