// collectiondomain.go - whole-domain collection across several archives.
//
// For a domain small enough to collect outright, a collection builds the best
// page set it can from every archive that has a block index on disk: list the
// domain's HTML 200 captures in each archive, then take each page from the
// newest archive that has it. A page that only an older archive holds is still
// collected, so the result is the union of the archives, with fresh copies
// winning, not whatever one archive happens to contain.
//
// The listings are the page-NNNNN.jsonl files ListCDX writes under the CDX
// directory, the same files a CDX probe or a Collect Domain job creates. They
// are reused when they exist and created when they do not.
package pipeline

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
)

// EstRecordsPerBlock is the rough number of CDX records in one cluster.idx
// block. It is the same estimate common_crawl_probe_cache uses.
const EstRecordsPerBlock = 3000

// HostEstimatedRecords estimates how many CDX records host has in crawl, from
// the block index alone: blocks that start inside the host's key range times the
// records per block. It makes no network request, so it is cheap enough to ask
// of every archive before deciding how to collect. The figure counts every
// record, not only HTML pages, so it runs high.
func HostEstimatedRecords(cfg Config, crawl, host string) (int, error) {
	lo, hi := surtBounds(host)
	_, inRange, err := selectBlocks(cfg.ClusterIdxPath(crawl), lo, hi)
	if err != nil {
		return 0, err
	}
	return inRange * EstRecordsPerBlock, nil
}

// ListedPage is one HTML 200 capture from a CDX listing.
type ListedPage struct {
	URLKey string
	URL    string
	Seg    Segment
}

// ListedPages returns the HTML 200 captures of host in crawl. It reads the
// saved page-NNNNN.jsonl listing when there is one, and otherwise lists the host
// from the archive (ListCDX) and reads what that wrote. reused reports which.
func ListedPages(ctx context.Context, cfg Config, lg Logger, crawl, host string) (pages []ListedPage, reused bool, err error) {
	pattern := filepath.Join(cfg.CDXDir(crawl, host), "page-*.jsonl")

	files, err := globJSONL(pattern)
	if err != nil {
		return nil, false, err
	}
	reused = len(files) > 0

	if !reused {
		n, lerr := ListCDX(ctx, cfg, lg, crawl, host, nil)
		if lerr != nil {
			return nil, false, lerr
		}
		if n == 0 {
			return nil, false, nil
		}
		if files, err = globJSONL(pattern); err != nil {
			return nil, false, err
		}
	}

	for _, path := range files {
		if err := checkCancelled(ctx); err != nil {
			return nil, reused, err
		}
		f, err := openJSONL(path)
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1024*1024), 10*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var rec map[string]any
			if json.Unmarshal([]byte(line), &rec) != nil {
				continue
			}
			filename, _ := rec["filename"].(string)
			offset, ok1 := toInt64(rec["offset"])
			length, ok2 := toInt64(rec["length"])
			if filename == "" || !ok1 || !ok2 {
				continue
			}
			u, _ := rec["url"].(string)
			ts, _ := rec["timestamp"].(string)
			key, _ := rec["urlkey"].(string)
			if key == "" {
				key = surtKey(u)
			}
			pages = append(pages, ListedPage{
				URLKey: key, URL: u,
				Seg: Segment{Filename: filename, Offset: offset, Length: length, URL: u, Timestamp: ts},
			})
		}
		f.Close()
	}
	return pages, reused, nil
}

// ArchivePages is one archive's listing, in the order archives are preferred.
type ArchivePages struct {
	CrawlID string
	Pages   []ListedPage
}

// SelectedPage is a page chosen for collection and the archive it comes from.
type SelectedPage struct {
	URL     string
	CrawlID string
	Seg     Segment
}

// MergeStats says what MergeNewestWins did.
type MergeStats struct {
	Listed     int            // records read across every archive
	Duplicates int            // older copies of a page a newer archive already supplied
	DroppedCap int            // distinct pages left out because the cap was reached
	PerArchive map[string]int // pages taken from each archive
}

// MergeNewestWins combines archive listings into one page set. archives must be
// ordered newest first. Each page, identified by its urlkey, comes from the
// first (newest) archive that has it, and within one archive from its latest
// capture. At most limit pages are kept, filled newest archive first, so a cap
// costs the oldest pages. limit <= 0 means no cap.
func MergeNewestWins(archives []ArchivePages, limit int) ([]SelectedPage, MergeStats) {
	stats := MergeStats{PerArchive: make(map[string]int)}
	seen := make(map[string]bool)
	var out []SelectedPage

	for _, a := range archives {
		stats.Listed += len(a.Pages)

		// Latest capture of each page within this archive.
		latest := make(map[string]int, len(a.Pages))
		for i, p := range a.Pages {
			if j, ok := latest[p.URLKey]; !ok || p.Seg.Timestamp > a.Pages[j].Seg.Timestamp {
				latest[p.URLKey] = i
			}
		}
		stats.Duplicates += len(a.Pages) - len(latest)

		for i, p := range a.Pages {
			if latest[p.URLKey] != i {
				continue
			}
			if seen[p.URLKey] {
				stats.Duplicates++
				continue
			}
			seen[p.URLKey] = true
			if limit > 0 && len(out) >= limit {
				stats.DroppedCap++
				continue
			}
			out = append(out, SelectedPage{URL: p.URL, CrawlID: a.CrawlID, Seg: p.Seg})
			stats.PerArchive[a.CrawlID]++
		}
	}
	return out, stats
}

// SummariseMerge formats MergeStats as one log line.
func SummariseMerge(selected []SelectedPage, s MergeStats) string {
	return fmt.Sprintf("%d page(s) selected from %d record(s) listed (%d older copies dropped, %d over the cap)",
		len(selected), s.Listed, s.Duplicates, s.DroppedCap)
}
