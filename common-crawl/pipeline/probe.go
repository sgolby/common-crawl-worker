// probe.go — "is this domain in Common Crawl, and roughly how big is it".
//
// Port of cmd/probe-domain-cdx. The two-call strategy is unchanged and was
// validated by hand against the live API (see notes-common-crawl.txt):
//
//  1. Rough count, near-free: pageSize=1&showNumPages=true. Returns only
//     {pages, pageSize, blocks} — a few dozen bytes, and it reads no CDX
//     records at all.
//  2. Existence proof, more expensive: limit=1 with restricted fields. This one
//     makes the server binary-search the ZipNum cluster index and decompress a
//     block, so it only runs for small domains where the page count alone is
//     not convincing.
package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// estRecordsPerBlock is a rough average. The resulting figure is an estimate
// and must be presented as one — never as a page count.
const estRecordsPerBlock = 3000

// existenceProofMaxPages caps when call 2 is worth the load on Common Crawl.
// Above this, a non-zero page count is confirmation enough.
const existenceProofMaxPages = 3

// ProbeResult is the outcome of a probe. It maps directly onto
// common_crawl_probe_cache.
type ProbeResult struct {
	CrawlID  string `json:"crawl_id"`
	Host     string `json:"host"`
	InCrawl  bool   `json:"in_crawl"`
	Pages    int    `json:"pages"`
	PageSize int    `json:"page_size"`
	Blocks   int    `json:"blocks"`

	// EstRecords is blocks * ~3000. An estimate, not a count.
	EstRecords int64 `json:"est_records"`

	// Sample* are populated only for small domains (pages <= 3). Empty is a
	// normal outcome, not an error.
	SampleURL       string `json:"sample_url"`
	SampleStatus    string `json:"sample_status"`
	SampleTimestamp string `json:"sample_timestamp"`
}

type numPagesResponse struct {
	Pages    int `json:"pages"`
	PageSize int `json:"pageSize"`
	Blocks   int `json:"blocks"`
}

type sampleRecord struct {
	Urlkey    string `json:"urlkey"`
	Timestamp string `json:"timestamp"`
	URL       string `json:"url"`
	Status    string `json:"status"`
}

// Probe checks whether host appears in the given crawl and estimates its size.
// An empty crawl means "resolve the latest crawl first"; the resolved id is
// returned in the result so the caller can cache against it.
func Probe(ctx context.Context, cfg Config, lg Logger, crawl, target string) (ProbeResult, error) {
	host := NormalizeToDomain(target)
	if host == "" {
		return ProbeResult{}, fmt.Errorf("could not extract a hostname from %q", target)
	}

	if crawl == "" {
		var err error
		crawl, err = LatestCrawlID(ctx, cfg, lg)
		if err != nil {
			return ProbeResult{}, err
		}
	}

	res := ProbeResult{CrawlID: crawl, Host: host}
	cdxAPI := CDXAPI(crawl)

	logf(lg, LevelInfo, StageProbe, "probing %s in %s", host, crawl)

	// ---- Call 1: near-free page count ------------------------------------
	countQuery := fmt.Sprintf(
		"%s?url=%s&matchType=domain&pageSize=1&showNumPages=true&output=json",
		cdxAPI, host,
	)

	data, err := cdxGet(ctx, cfg, lg, StageProbe, countQuery, 0)
	if err != nil {
		return res, fmt.Errorf("querying the Common Crawl index: %w", err)
	}

	var info numPagesResponse
	if err := json.Unmarshal(data, &info); err != nil {
		snippet := data
		if len(snippet) > 400 {
			snippet = snippet[:400]
		}
		return res, fmt.Errorf("parsing the index response: %v (raw: %q)", err, snippet)
	}

	res.Pages = info.Pages
	res.PageSize = info.PageSize
	res.Blocks = info.Blocks
	res.InCrawl = info.Pages > 0
	res.EstRecords = int64(info.Blocks) * estRecordsPerBlock

	if !res.InCrawl {
		logf(lg, LevelInfo, StageProbe, "%s is not present in %s", host, crawl)
		return res, nil
	}

	logf(lg, LevelInfo, StageProbe, "%s found in %s — %d pages, %d blocks, roughly %s records",
		host, crawl, res.Pages, res.Blocks, commaInt(int(res.EstRecords)))

	// ---- Call 2: existence proof, small domains only ---------------------
	if info.Pages > existenceProofMaxPages {
		logf(lg, LevelDebug, StageProbe,
			"skipping the existence-proof call: %d pages is confirmation enough", info.Pages)
		return res, nil
	}

	sampleQuery := fmt.Sprintf(
		"%s?url=%s&matchType=domain&limit=1&fl=urlkey,timestamp,url,status&output=json",
		cdxAPI, host,
	)

	sampleData, err := cdxGet(ctx, cfg, lg, StageProbe, sampleQuery, 0)
	if err != nil {
		// The count already answered the question the user asked. A failed
		// confirmation call is worth a warning, not a failed job.
		logf(lg, LevelWarn, StageProbe, "existence-proof call failed: %v", err)
		return res, nil
	}

	var rec sampleRecord
	sc := bufio.NewScanner(bytes.NewReader(sampleData))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if err := json.Unmarshal([]byte(line), &rec); err == nil {
			res.SampleURL = rec.URL
			res.SampleStatus = rec.Status
			res.SampleTimestamp = rec.Timestamp
			break
		}
	}

	if res.SampleURL == "" {
		logf(lg, LevelWarn, StageProbe, "no sample record returned despite a non-zero page count")
	} else {
		logf(lg, LevelInfo, StageProbe, "sample record: %s (status %s, %s)",
			res.SampleURL, res.SampleStatus, res.SampleTimestamp)
	}

	return res, nil
}
