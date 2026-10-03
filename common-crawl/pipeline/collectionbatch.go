// collectionbatch.go - batched CDX lookup and segment helpers for collections.
//
// ListCDXForURL answers one URL at a time. That is right for a single page, but
// it re-reads the whole block index (cluster.idx, 100 to 250MB) for every call,
// so two thousand URLs would mean two thousand passes over it. Here the URLs are
// known up front, so each archive is read once for the whole set: the block
// index once per host, and every CDX block at most once however many of the
// URLs fall inside it.
package pipeline

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// OnDiskCrawls returns the crawls that have a cluster.idx on disk, in the order
// given. Collections look URLs up only in these archives.
func OnDiskCrawls(cfg Config, crawls []string) []string {
	var out []string
	for _, c := range crawls {
		if info, err := os.Stat(cfg.ClusterIdxPath(c)); err == nil && info.Size() > 0 {
			out = append(out, c)
		}
	}
	return out
}

var crawlYearRe = regexp.MustCompile(`^CC-MAIN-(\d{4})`)

// crawlYear returns the year in a crawl id such as CC-MAIN-2026-34, or 0 when
// there is none. The one-off id CC-MAIN-2008-2009 counts as 2008.
func crawlYear(id string) int {
	m := crawlYearRe.FindStringSubmatch(id)
	if m == nil {
		return 0
	}
	y, _ := strconv.Atoi(m[1])
	return y
}

// SelectCollectionArchives picks the archives a collection looks in, from the
// ones that are on disk. crawls must be newest first.
//
// Every archive's block index is held in memory while it is used (about 100 to
// 165MB each), so using all of them costs more RAM than the cache is allowed.
// The choice is the newest `recent` archives, for fresh pages, plus the newest
// archive of every other year, for older pages the recent ones lack. A year
// that already has an archive among the recent ones adds nothing more.
func SelectCollectionArchives(crawls []string, recent int) []string {
	var out []string
	years := make(map[int]bool)

	for i, c := range crawls {
		if i >= recent {
			break
		}
		out = append(out, c)
		years[crawlYear(c)] = true
	}
	for i := recent; i < len(crawls); i++ {
		y := crawlYear(crawls[i])
		if y != 0 && years[y] {
			continue
		}
		years[y] = true
		out = append(out, crawls[i])
	}
	return out
}

// maxSeedRedirects bounds how many redirects the seed lookup follows.
const maxSeedRedirects = 8

// ResolveSeed looks one URL up across crawls and follows the redirects the
// archives recorded, so a seed captured as a 301 to another page resolves to the
// page it led to. It uses the same key-based lookup as ResolveAll, which reads
// one or two CDX blocks per archive. The older single-URL lookup scans every
// block of the host, which for a large site is hundreds of blocks per archive.
func ResolveSeed(ctx context.Context, cfg Config, lg Logger, crawls []string, seedURL string) (ResolvedURL, error) {
	return resolveSeedWith(seedURL, func(u string) (ResolvedURL, error) {
		res, err := ResolveAll(ctx, cfg, lg, crawls, []string{u})
		if err != nil {
			return ResolvedURL{}, err
		}
		return res[u], nil
	})
}

// resolveSeedWith is ResolveSeed with the lookup passed in, so the redirect
// handling can be tested without the network.
func resolveSeedWith(start string, resolve func(string) (ResolvedURL, error)) (ResolvedURL, error) {
	current := start
	visited := map[string]bool{normalizeSingleURL(start): true}

	for hop := 0; ; hop++ {
		res, err := resolve(current)
		if err != nil {
			return ResolvedURL{}, err
		}
		if res.Outcome != CollectionRedirect || res.RedirectTo == "" {
			return res, nil
		}
		if hop >= maxSeedRedirects {
			res.Detail = fmt.Sprintf("more than %d redirects from %s", maxSeedRedirects, start)
			return res, nil
		}
		next := normalizeSingleURL(res.RedirectTo)
		if visited[next] {
			res.Detail = "redirect loop at " + res.RedirectTo
			return res, nil
		}
		visited[next] = true
		current = res.RedirectTo
	}
}

// lookupBest accumulates what one archive says about one wanted URL.
type lookupBest struct {
	orig    string
	best200 *singleURLMatch // newest HTML 200 capture
	other   *singleURLMatch // newest capture of any other kind (redirect, 404, ...)
}

// ResolveAll looks every URL in urls up across crawls, newest archive first,
// and returns one ResolvedURL per URL. An HTML 200 resolves the URL. A 404 or
// 410, or a redirect, ends the search for that URL. No usable record sends it on
// to the next older archive. The work is batched per archive.
//
// An archive that cannot be read at all (its block index will not download) is
// logged and skipped. Rate-limiting and cancellation come back as the error.
func ResolveAll(ctx context.Context, cfg Config, lg Logger, crawls, urls []string) (map[string]ResolvedURL, error) {
	out := make(map[string]ResolvedURL, len(urls))

	seen := make(map[string]bool, len(urls))
	var remaining []string
	for _, u := range urls {
		if !seen[u] {
			seen[u] = true
			remaining = append(remaining, u)
		}
	}

	var lastIssue string
	for _, crawl := range crawls {
		if len(remaining) == 0 {
			break
		}
		if err := checkCancelled(ctx); err != nil {
			return out, err
		}

		found, blocks, err := lookupInArchive(ctx, cfg, lg, crawl, remaining)
		if err != nil {
			if errors.Is(err, ErrRateLimited) || ctx.Err() != nil {
				return out, err
			}
			lastIssue = fmt.Sprintf("archive %s could not be read: %s", crawl, firstLineOf(err.Error()))
			logf(lg, LevelWarn, "", "%s", lastIssue)
			continue
		}

		var next []string
		resolved, gone, redirect := 0, 0, 0
		for _, u := range remaining {
			lb := found[u]
			switch {
			case lb != nil && lb.best200 != nil:
				m := lb.best200
				out[u] = ResolvedURL{Outcome: CollectionResolved, CrawlID: crawl, Segment: Segment{
					Filename: m.filename, Offset: m.offset, Length: m.length,
					URL: m.recURL, Timestamp: m.timestamp,
				}}
				resolved++
				continue
			case lb != nil && lb.other != nil:
				status := 0
				fmt.Sscanf(lb.other.status, "%d", &status)
				switch {
				case status == 404 || status == 410:
					out[u] = ResolvedURL{Outcome: CollectionGone, Status: status,
						Detail: fmt.Sprintf("HTTP %d in %s", status, crawl)}
					gone++
					continue
				case status >= 300 && status < 400:
					out[u] = ResolvedURL{Outcome: CollectionRedirect, Status: status,
						RedirectTo: lb.other.redirect,
						Detail:     fmt.Sprintf("HTTP %d redirect in %s", status, crawl)}
					redirect++
					continue
				}
			}
			next = append(next, u)
		}

		logf(lg, LevelInfo, "", "archive %s: %d resolved, %d gone, %d redirect, %d still unresolved (%d CDX block fetch(es) for %d URL(s))",
			crawl, resolved, gone, redirect, len(next), blocks, len(remaining))
		remaining = next
	}

	for _, u := range remaining {
		detail := "no capture in the archives checked"
		if lastIssue != "" {
			detail += "; " + lastIssue
		}
		out[u] = ResolvedURL{Outcome: CollectionNotInCC, Detail: detail}
	}
	return out, nil
}

// lookupInArchive finds the CDX records for urls in one archive. Returns the
// matches keyed by the original URL and the number of CDX blocks fetched.
func lookupInArchive(ctx context.Context, cfg Config, lg Logger, crawl string, urls []string) (map[string]*lookupBest, int, error) {
	base := fmt.Sprintf("%s/cc-index/collections/%s/indexes", commonCrawlDataURL, crawl)

	// The block index is read from disk only. Collections never download it, so
	// an archive whose cluster.idx is missing is skipped by the caller.
	clusterPath := cfg.ClusterIdxPath(crawl)
	if info, err := os.Stat(clusterPath); err != nil || info.Size() == 0 {
		return nil, 0, fmt.Errorf("the block index for %s is not on disk at %s", crawl, clusterPath)
	}

	type wanted struct {
		key   string
		entry *lookupBest
	}
	byHost := make(map[string][]wanted)
	byNorm := make(map[string][]*lookupBest)
	wantKeys := make(map[string]bool)
	found := make(map[string]*lookupBest, len(urls))

	for _, u := range urls {
		host := NormalizeToDomain(u)
		key := surtKey(u)
		if host == "" || key == "" {
			continue
		}
		e := &lookupBest{orig: u}
		found[u] = e
		byHost[host] = append(byHost[host], wanted{key: key, entry: e})
		n := normalizeSingleURL(u)
		byNorm[n] = append(byNorm[n], e)
		wantKeys[key] = true
	}

	// Choose the blocks that can hold each URL's key.
	var need []clusterBlock
	for host, ws := range byHost {
		if err := checkCancelled(ctx); err != nil {
			return nil, 0, err
		}
		lo, hi := surtBounds(host)
		blocks, _, err := selectBlocks(clusterPath, lo, hi)
		if err != nil {
			return nil, 0, fmt.Errorf("scanning the block index for %s: %w", host, err)
		}
		if len(blocks) == 0 {
			continue
		}
		chosen := make(map[int]bool)
		for _, w := range ws {
			// first is the first block that starts at or after the key. The block
			// before it can hold the key in its middle or at its end, and every
			// block starting exactly on the key continues it.
			first := sort.Search(len(blocks), func(i int) bool { return urlkeyOf(blocks[i].key) >= w.key })
			if first > 0 {
				chosen[first-1] = true
			}
			for j := first; j < len(blocks) && urlkeyOf(blocks[j].key) == w.key; j++ {
				chosen[j] = true
			}
		}
		idx := make([]int, 0, len(chosen))
		for i := range chosen {
			idx = append(idx, i)
		}
		sort.Ints(idx)
		for _, i := range idx {
			need = append(need, blocks[i])
		}
	}

	// Fetch each block once, politely, and match every record in it.
	consecutive := 0
	fetched := 0
	for i, b := range need {
		if err := checkCancelled(ctx); err != nil {
			return nil, fetched, err
		}
		data, err := rangeFetch(ctx, cfg, base+"/"+b.file, b.offset, b.length)
		if err != nil {
			if ctx.Err() != nil {
				return nil, fetched, ctx.Err()
			}
			consecutive++
			logf(lg, LevelWarn, "", "CDX block %d of %d failed: %v", i+1, len(need), err)
			if consecutive >= singleURLMaxConsecFailures {
				return nil, fetched, fmt.Errorf("aborting: %d consecutive block-fetch failures (likely rate-limited by Common Crawl CDN): %w",
					singleURLMaxConsecFailures, ErrRateLimited)
			}
			continue
		}
		consecutive = 0
		fetched++

		if err := matchBlock(data, wantKeys, byNorm); err != nil {
			logf(lg, LevelWarn, "", "CDX block %d of %d could not be read: %v", i+1, len(need), err)
		}

		if i < len(need)-1 {
			if err := sleepCtx(ctx, singleURLBlockPacingDelay); err != nil {
				return nil, fetched, err
			}
		}
	}
	return found, fetched, nil
}

// matchBlock reads one gzip CDX block and records every capture that belongs to
// a wanted URL. A line is only parsed when its urlkey is one we asked for, and
// the record is then confirmed by comparing normalised URLs.
func matchBlock(gzData []byte, wantKeys map[string]bool, byNorm map[string][]*lookupBest) error {
	gz, err := gzip.NewReader(bytes.NewReader(gzData))
	if err != nil {
		return err
	}
	defer gz.Close()

	sc := bufio.NewScanner(gz)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		jsonStart := bytes.IndexByte(line, '{')
		if jsonStart <= 0 {
			continue
		}
		prefix := strings.Fields(string(line[:jsonStart]))
		if len(prefix) < 2 || !wantKeys[prefix[0]] {
			continue
		}
		timestamp := prefix[1]

		var rec map[string]any
		if err := json.Unmarshal(line[jsonStart:], &rec); err != nil {
			continue
		}
		recURL, _ := rec["url"].(string)
		entries := byNorm[normalizeSingleURL(recURL)]
		if len(entries) == 0 {
			continue
		}

		status, _ := rec["status"].(string)
		mime, _ := rec["mime"].(string)
		filename, _ := rec["filename"].(string)
		redirect, _ := rec["redirect"].(string)
		offset, ok1 := toInt64(rec["offset"])
		length, ok2 := toInt64(rec["length"])
		if !ok1 || !ok2 || filename == "" {
			continue
		}
		m := &singleURLMatch{
			filename: filename, offset: offset, length: length, recURL: recURL,
			timestamp: timestamp, status: status, mime: mime, redirect: redirect,
		}

		isHTML200 := status == "200" && strings.Contains(strings.ToLower(mime), "text/html")
		for _, e := range entries {
			if isHTML200 {
				if e.best200 == nil || timestamp > e.best200.timestamp {
					e.best200 = m
				}
			} else if e.other == nil || timestamp > e.other.timestamp {
				e.other = m
			}
		}
	}
	return sc.Err()
}

// SegmentPath is the local file a downloaded segment is written to.
func SegmentPath(outDir string, seg Segment) (string, error) {
	return segmentOutputPath(outDir, seg)
}

// SegmentComplete reports whether the segment's file is on disk at the size the
// CDX record promised.
func SegmentComplete(path string, seg Segment) bool {
	return isCompleteSegment(path, seg.Length)
}

// SortSegments orders segments by WARC filename then offset, which is the order
// DownloadBatch requires so adjacent captures coalesce into one range request.
func SortSegments(segs []Segment) {
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].Filename != segs[j].Filename {
			return segs[i].Filename < segs[j].Filename
		}
		return segs[i].Offset < segs[j].Offset
	})
}
