// probe.go — "is this domain in Common Crawl, and roughly how big is it".
//
// Uses the same cluster.idx + block-count approach as cdxlist.go and
// singleurl.go — no calls to index.commoncrawl.org. Block count from
// cluster.idx is sufficient to answer "is this domain present" and
// "roughly how many records" without touching the unreliable CDX search API.
package pipeline

import (
	"context"
	"fmt"
)

// estRecordsPerBlock is a rough average. The resulting figure is an estimate
// and must be presented as one — never as a page count.
const estRecordsPerBlock = 3000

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

	// Sample* are not populated by the cluster.idx probe — they required the
	// old index.commoncrawl.org existence-proof call. Left as empty strings.
	SampleURL       string `json:"sample_url"`
	SampleStatus    string `json:"sample_status"`
	SampleTimestamp string `json:"sample_timestamp"`
}

// Probe checks whether host appears in the given crawl and estimates its size
// by counting index blocks in cluster.idx. Does not contact index.commoncrawl.org.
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

	logf(lg, LevelInfo, StageProbe, "estimating pages for %s in %s", host, crawl)

	base := fmt.Sprintf("%s/cc-index/collections/%s/indexes", commonCrawlDataURL, crawl)
	clusterPath, err := ensureClusterIdx(ctx, cfg, lg, crawl, base)
	if err != nil {
		return res, err
	}

	lo, hi := surtBounds(host)
	_, inRange, err := selectBlocks(clusterPath, lo, hi)
	if err != nil {
		return res, fmt.Errorf("scanning the block index for %s: %w", host, err)
	}

	// Only count blocks whose key falls within [lo, hi). The straddle block
	// before the range is fetched during ListCDX for completeness, but its
	// presence alone does not mean the domain has pages in this crawl.
	res.Blocks = inRange
	res.Pages = inRange
	res.InCrawl = inRange > 0
	res.EstRecords = int64(inRange) * estRecordsPerBlock

	if !res.InCrawl {
		logf(lg, LevelInfo, StageProbe, "%s is not present in %s", host, crawl)
		return res, nil
	}

	logf(lg, LevelInfo, StageProbe, "%s found in %s — %d blocks, roughly %s records",
		host, crawl, res.Blocks, commaInt(int(res.EstRecords)))

	return res, nil
}
