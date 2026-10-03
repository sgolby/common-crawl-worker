// blockindex.go - in-memory cache of parsed cluster.idx files.
//
// cluster.idx is the table of contents for one archive's CDX data: one line per
// block of about 3,000 records, giving the block's first key and where the block
// lives (see cdxlist.go). It is 100MB or more, immutable once published, and
// sorted. Scanning it line by line for every lookup costs parsing time on every
// call; parsed once into sorted arrays, a lookup is a binary search.
//
// The cache lives in the worker process, is shared by every job type in it, and
// is empty after a restart (the first lookup per archive re-reads the file). The
// cap counts the parsed data only; the Go heap runs above it (see memory.go in
// the worker, which sets a soft limit for the whole heap). It
// is capped by size: when the parsed indexes together pass the limit, the least
// recently used archive is dropped. The limit is COMMON_CRAWL_BLOCK_INDEX_CACHE_MB
// in the worker (default 1536), and 0 turns the cache off, which falls back to
// scanning the file as before.
package pipeline

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultBlockIndexCacheMB is the cache size limit when none is configured.
const DefaultBlockIndexCacheMB = 1536

// blockIndex is one parsed cluster.idx, held as parallel arrays rather than a
// slice of structs so the per-line overhead stays small.
type blockIndex struct {
	keys    []string // first key of each block: "<urlkey> <timestamp>"
	fileIdx []uint16 // index into files
	offsets []int64
	lengths []int64
	files   []string // distinct CDX file names, e.g. cdx-00000.gz

	sorted bool  // keys are in ascending order, which the binary search needs
	bytes  int64 // estimated memory held, used for the size cap
}

// block returns line i as a clusterBlock.
func (ix *blockIndex) block(i int) clusterBlock {
	return clusterBlock{key: ix.keys[i], file: ix.files[ix.fileIdx[i]], offset: ix.offsets[i], length: ix.lengths[i]}
}

// selectRange is selectBlocksScan answered by binary search: the last block that
// starts before lo (it can hold the start of the range), then every block that
// starts in [lo, hi), and the number of blocks in that range.
func (ix *blockIndex) selectRange(lo, hi string) ([]clusterBlock, int) {
	start := sort.SearchStrings(ix.keys, lo)
	end := sort.SearchStrings(ix.keys, hi)
	if end < start {
		end = start
	}

	out := make([]clusterBlock, 0, end-start+1)
	if start > 0 {
		out = append(out, ix.block(start-1))
	}
	for i := start; i < end; i++ {
		out = append(out, ix.block(i))
	}
	return out, end - start
}

// parseBlockIndex reads a cluster.idx file into a blockIndex.
func parseBlockIndex(path string) (*blockIndex, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	ix := &blockIndex{sorted: true}
	fileSlot := make(map[string]uint16)
	var keyBytes int64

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
		offset, err1 := strconv.ParseInt(fields[2], 10, 64)
		length, err2 := strconv.ParseInt(fields[3], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}

		slot, ok := fileSlot[fields[1]]
		if !ok {
			if len(ix.files) >= 1<<16 {
				return nil, fmt.Errorf("%s lists more than 65535 distinct CDX files", path)
			}
			slot = uint16(len(ix.files))
			ix.files = append(ix.files, fields[1])
			fileSlot[fields[1]] = slot
		}

		if n := len(ix.keys); n > 0 && fields[0] < ix.keys[n-1] {
			ix.sorted = false
		}
		// Clone the key so it does not keep the whole line's backing array alive.
		key := strings.Clone(fields[0])
		ix.keys = append(ix.keys, key)
		ix.fileIdx = append(ix.fileIdx, slot)
		ix.offsets = append(ix.offsets, offset)
		ix.lengths = append(ix.lengths, length)
		keyBytes += int64(len(key))
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}

	// Key bytes, plus per block: the string header (16), offset (8), length (8),
	// file slot (2). Slice growth slack and allocator rounding add roughly 10%
	// on top (measured on a real 886,074-block file: 96MB counted, 105MB held),
	// so the total is scaled up to keep the size cap honest.
	n := int64(len(ix.keys))
	ix.bytes = (keyBytes + n*(16+8+8+2)) * 11 / 10
	return ix, nil
}

// blockIndexEntry is one cached archive. ready is closed once ix or err is set,
// so concurrent first lookups wait for one parse instead of each doing their own.
type blockIndexEntry struct {
	ready chan struct{}
	ix    *blockIndex
	err   error

	size     int64 // file size when parsed, to notice a replaced file
	modTime  time.Time
	lastUsed time.Time
}

type blockIndexCacheT struct {
	mu       sync.Mutex
	entries  map[string]*blockIndexEntry
	limit    int64 // bytes; 0 disables the cache
	hits     int64
	misses   int64
	evicted  int64
	curBytes int64
}

var blockIndexCache = &blockIndexCacheT{
	entries: make(map[string]*blockIndexEntry),
	limit:   int64(DefaultBlockIndexCacheMB) << 20,
}

// SetBlockIndexCacheLimitMB sets the cache size limit. 0 disables the cache.
// Negative values keep the default.
func SetBlockIndexCacheLimitMB(mb int) {
	if mb < 0 {
		mb = DefaultBlockIndexCacheMB
	}
	c := blockIndexCache
	c.mu.Lock()
	c.limit = int64(mb) << 20
	c.evictLocked(nil)
	c.mu.Unlock()
}

// BlockIndexCacheStats reports the cache for the worker's status output.
func BlockIndexCacheStats() (archives int, bytes int64, hits, misses, evicted int64) {
	c := blockIndexCache
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, e := range c.entries {
		if e.ix != nil {
			archives++
		}
	}
	return archives, c.curBytes, c.hits, c.misses, c.evicted
}

// get returns the parsed index for path, parsing it on first use or when the
// file has changed. ok is false when the cache is off or the file is not in
// ascending order, and the caller should scan the file instead.
func (c *blockIndexCacheT) get(path string) (ix *blockIndex, ok bool, err error) {
	c.mu.Lock()
	if c.limit <= 0 {
		c.mu.Unlock()
		return nil, false, nil
	}

	info, statErr := os.Stat(path)
	if statErr != nil {
		c.mu.Unlock()
		return nil, false, statErr
	}

	e := c.entries[path]
	if e != nil && e.ix != nil && (e.size != info.Size() || !e.modTime.Equal(info.ModTime())) {
		c.curBytes -= e.ix.bytes
		delete(c.entries, path)
		e = nil
	}

	if e != nil {
		c.hits++
		e.lastUsed = time.Now()
		c.mu.Unlock()
		<-e.ready
		if e.err != nil {
			return nil, false, e.err
		}
		return e.ix, e.ix.sorted, nil
	}

	c.misses++
	e = &blockIndexEntry{ready: make(chan struct{}), size: info.Size(), modTime: info.ModTime(), lastUsed: time.Now()}
	c.entries[path] = e
	c.mu.Unlock()

	parsed, perr := parseBlockIndex(path)

	c.mu.Lock()
	if perr != nil {
		e.err = perr
		delete(c.entries, path)
	} else {
		e.ix = parsed
		c.curBytes += parsed.bytes
		c.evictLocked(e)
	}
	c.mu.Unlock()
	close(e.ready)

	if perr != nil {
		return nil, false, perr
	}
	return parsed, parsed.sorted, nil
}

// evictLocked drops least recently used archives until the cache is back under
// its limit. keep, when set, is never dropped, so one archive larger than the
// limit is still held while it is in use. Caller holds c.mu.
func (c *blockIndexCacheT) evictLocked(keep *blockIndexEntry) {
	for c.curBytes > c.limit {
		var oldestPath string
		var oldest *blockIndexEntry
		for p, e := range c.entries {
			if e == keep || e.ix == nil {
				continue
			}
			if oldest == nil || e.lastUsed.Before(oldest.lastUsed) {
				oldest, oldestPath = e, p
			}
		}
		if oldest == nil {
			return
		}
		c.curBytes -= oldest.ix.bytes
		delete(c.entries, oldestPath)
		c.evicted++
	}
}

// selectBlocks returns the CDX blocks that can hold keys in [lo, hi), answered
// from the in-memory index when it is available and by scanning the file
// otherwise. Both give the same blocks.
func selectBlocks(path, lo, hi string) (blocks []clusterBlock, inRange int, err error) {
	if ix, ok, gerr := blockIndexCache.get(path); gerr == nil && ok {
		blocks, inRange = ix.selectRange(lo, hi)
		return blocks, inRange, nil
	}
	return selectBlocksScan(path, lo, hi)
}
