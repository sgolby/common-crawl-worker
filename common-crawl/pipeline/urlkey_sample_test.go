// urlkey_sample_test.go - checks surtKey against real CDX records.
//
// Skipped unless URLKEY_SAMPLE names a tab-separated file of
// "urlkey<TAB>url<TAB>status<TAB>mime" lines taken from page-*.jsonl.bz2 files
// under /var/warc/indexes. This is how surtKey was verified before the batch
// lookup was built on it.
package pipeline

import (
	"bufio"
	"os"
	"strings"
	"testing"
)

func TestSurtKeyAgainstSample(t *testing.T) {
	path := os.Getenv("URLKEY_SAMPLE")
	if path == "" {
		t.Skip("URLKEY_SAMPLE not set")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	total, bad := 0, 0
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 4*1024*1024)
	for sc.Scan() {
		parts := strings.Split(sc.Text(), "\t")
		if len(parts) < 2 {
			continue
		}
		total++
		if got := surtKey(parts[1]); got != parts[0] {
			bad++
			if bad <= 25 {
				t.Errorf("url %s\n   want %s\n   got  %s", parts[1], parts[0], got)
			}
		}
	}
	t.Logf("%d records checked, %d mismatched (%.2f%%)", total, bad, float64(bad)/float64(total)*100)
	if total == 0 {
		t.Fatal("no records in sample")
	}
	if float64(bad)/float64(total) > 0.001 {
		t.Fatalf("more than 0.1%% of urlkeys do not match")
	}
}
