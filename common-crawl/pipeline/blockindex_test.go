// blockindex_test.go - the in-memory block index must answer exactly what the
// line-by-line scan of cluster.idx answers.
//
// TestBlockIndexMatchesScan uses a small synthetic file and always runs.
// TestBlockIndexRealFile runs only when CLUSTER_IDX_SAMPLE names a real
// cluster.idx (copy one from /var/warc/indexes/<crawl>/cluster.idx on the worker host); it
// also reports the memory the parsed index holds.
package pipeline

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func writeSyntheticIdx(t *testing.T, n int) string {
	t.Helper()
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "com,site%05d)/page%06d 2026%010d\tcdx-%05d.gz\t%d\t%d\t%d\n", i/3, i, i, i/100, i*1000, 900+i%50, i)
	}
	path := filepath.Join(t.TempDir(), "cluster.idx")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func compareRanges(t *testing.T, path string, ix *blockIndex, ranges [][2]string) {
	t.Helper()
	for _, r := range ranges {
		want, wantIn, err := selectBlocksScan(path, r[0], r[1])
		if err != nil {
			t.Fatal(err)
		}
		got, gotIn := ix.selectRange(r[0], r[1])
		same := len(got) == len(want)
		for i := 0; same && i < len(got); i++ {
			same = reflect.DeepEqual(got[i], want[i])
		}
		if gotIn != wantIn || !same {
			t.Fatalf("range [%q,%q): scan gave %d blocks (%d in range), index gave %d (%d in range)",
				r[0], r[1], len(want), wantIn, len(got), gotIn)
		}
	}
}

func TestBlockIndexMatchesScan(t *testing.T) {
	path := writeSyntheticIdx(t, 3000)
	ix, err := parseBlockIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	if !ix.sorted {
		t.Fatal("synthetic file should be sorted")
	}

	ranges := [][2]string{
		{"", "com,site00000)"},               // nothing before, nothing in range
		{"com,site00010)", "com,site00010-"}, // one host
		{"com,site00500)", "com,site00600-"}, // many hosts
		{"com,site99999)", "com,site99999-"}, // past the end
		{"a", "z"},                           // everything
		{"com,site00000)/page0 ", "com,site00000)/page0 \xff"},
	}
	compareRanges(t, path, ix, ranges)
}

func TestBlockIndexRealFile(t *testing.T) {
	path := os.Getenv("CLUSTER_IDX_SAMPLE")
	if path == "" {
		t.Skip("CLUSTER_IDX_SAMPLE not set")
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	ix, err := parseBlockIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)

	held := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("%d blocks, %d distinct CDX files, sorted=%v", len(ix.keys), len(ix.files), ix.sorted)
	t.Logf("estimate %d MB, measured heap growth %d MB (%.0f bytes per block)",
		ix.bytes>>20, held>>20, float64(held)/float64(len(ix.keys)))
	if !ix.sorted {
		t.Fatal("real cluster.idx is not in ascending key order; the binary search cannot be used on it")
	}

	// Ranges taken from real keys: each host's range, as surtBounds builds it.
	rng := rand.New(rand.NewSource(1))
	var ranges [][2]string
	for i := 0; i < 150; i++ {
		k := urlkeyOf(ix.keys[rng.Intn(len(ix.keys))])
		close := strings.IndexByte(k, ')')
		if close < 0 {
			continue
		}
		host := strings.Split(k[:close], ",")
		for a, b := 0, len(host)-1; a < b; a, b = a+1, b-1 {
			host[a], host[b] = host[b], host[a]
		}
		lo, hi := surtBounds(strings.Join(host, "."))
		ranges = append(ranges, [2]string{lo, hi})
	}
	ranges = append(ranges, [2]string{"", "0"}, [2]string{"zzzz", "zzzzz"})
	compareRanges(t, path, ix, ranges)
	t.Logf("%d ranges answered identically by the scan and the index", len(ranges))
	runtime.KeepAlive(ix)
}

func TestBlockIndexCacheEvicts(t *testing.T) {
	a := writeSyntheticIdx(t, 4000)
	b := writeSyntheticIdx(t, 4000)

	c := &blockIndexCacheT{entries: make(map[string]*blockIndexEntry), limit: 1}
	if _, _, err := c.get(a); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.get(b); err != nil {
		t.Fatal(err)
	}
	// A limit of 1 byte can hold only the entry in use.
	if len(c.entries) != 1 {
		t.Fatalf("expected 1 cached archive after eviction, got %d", len(c.entries))
	}
	if c.evicted != 1 {
		t.Fatalf("expected 1 eviction, got %d", c.evicted)
	}

	c.limit = 0
	if _, ok, _ := c.get(a); ok {
		t.Fatal("a limit of 0 must disable the cache")
	}
}

// TestHostEstimateRealFile prints the block-based size estimate for a few hosts,
// the figure a collection compares with its page limit to choose between the
// whole domain and the seed plus its outlinks.
func TestHostEstimateRealFile(t *testing.T) {
	path := os.Getenv("CLUSTER_IDX_SAMPLE")
	if path == "" {
		t.Skip("CLUSTER_IDX_SAMPLE not set")
	}
	for _, host := range []string{"robohub.org", "blizzard.com", "en.wikipedia.org", "youtube.com", "google.com"} {
		lo, hi := surtBounds(host)
		_, inRange, err := selectBlocks(path, lo, hi)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%-18s %6d block(s) start in range, estimated %9d records", host, inRange, inRange*EstRecordsPerBlock)
	}
}
