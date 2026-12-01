// collectionarchives_test.go - the archive selection on a real list.
package pipeline

import (
	"reflect"
	"testing"
)

func TestSelectCollectionArchives(t *testing.T) {
	// The 16 archives with a cluster.idx on the worker host, newest first.
	onDisk := []string{
		"CC-MAIN-2026-39", "CC-MAIN-2026-34", "CC-MAIN-2026-30", "CC-MAIN-2026-25",
		"CC-MAIN-2026-04", "CC-MAIN-2025-51", "CC-MAIN-2025-05", "CC-MAIN-2024-51",
		"CC-MAIN-2024-46", "CC-MAIN-2024-10", "CC-MAIN-2023-50", "CC-MAIN-2023-06",
		"CC-MAIN-2022-49", "CC-MAIN-2022-05", "CC-MAIN-2020-05", "CC-MAIN-2008-2009",
	}
	want := []string{
		"CC-MAIN-2026-39", "CC-MAIN-2026-34", "CC-MAIN-2026-30", "CC-MAIN-2026-25",
		"CC-MAIN-2025-51", "CC-MAIN-2024-51", "CC-MAIN-2023-50", "CC-MAIN-2022-49",
		"CC-MAIN-2020-05", "CC-MAIN-2008-2009",
	}
	if got := SelectCollectionArchives(onDisk, 4); !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
}

func TestSelectCollectionArchivesShortList(t *testing.T) {
	two := []string{"CC-MAIN-2026-39", "CC-MAIN-2026-34"}
	if got := SelectCollectionArchives(two, 4); !reflect.DeepEqual(got, two) {
		t.Fatalf("a list shorter than the recent count must come back whole, got %v", got)
	}
	if got := SelectCollectionArchives(nil, 4); len(got) != 0 {
		t.Fatalf("empty in, empty out, got %v", got)
	}
}

func TestCrawlYear(t *testing.T) {
	for id, want := range map[string]int{"CC-MAIN-2026-39": 2026, "CC-MAIN-2008-2009": 2008, "nonsense": 0} {
		if got := crawlYear(id); got != want {
			t.Errorf("crawlYear(%q) = %d, want %d", id, got, want)
		}
	}
}
