// collectiondomain_test.go - the archive merge must give each page once, from
// the newest archive that has it, and keep pages only an older archive holds.
package pipeline

import "testing"

func page(key, ts string) ListedPage {
	return ListedPage{URLKey: key, URL: "https://example.org/" + key,
		Seg: Segment{Filename: "w-" + ts, Offset: 1, Length: 2, Timestamp: ts}}
}

func TestMergeNewestWins(t *testing.T) {
	archives := []ArchivePages{
		{CrawlID: "CC-MAIN-2026-34", Pages: []ListedPage{page("a", "20260801"), page("b", "20260801")}},
		{CrawlID: "CC-MAIN-2023-06", Pages: []ListedPage{page("b", "20230101"), page("c", "20230101"), page("d", "20230101"),
			page("d", "20230201")}},
	}

	got, st := MergeNewestWins(archives, 0)
	from := map[string]string{}
	for _, p := range got {
		from[p.URL[len("https://example.org/"):]] = p.CrawlID
	}

	want := map[string]string{"a": "CC-MAIN-2026-34", "b": "CC-MAIN-2026-34", "c": "CC-MAIN-2023-06", "d": "CC-MAIN-2023-06"}
	if len(from) != len(want) {
		t.Fatalf("got %d pages, want %d: %v", len(from), len(want), from)
	}
	for k, v := range want {
		if from[k] != v {
			t.Errorf("page %s from %s, want %s", k, from[k], v)
		}
	}
	for _, p := range got {
		if p.URL == "https://example.org/d" && p.Seg.Timestamp != "20230201" {
			t.Errorf("page d should use its latest capture, got %s", p.Seg.Timestamp)
		}
	}
	if st.Listed != 6 || st.Duplicates != 2 {
		t.Errorf("stats listed=%d duplicates=%d, want 6 and 2", st.Listed, st.Duplicates)
	}
}

func TestMergeNewestWinsCapKeepsNewest(t *testing.T) {
	archives := []ArchivePages{
		{CrawlID: "new", Pages: []ListedPage{page("a", "2"), page("b", "2")}},
		{CrawlID: "old", Pages: []ListedPage{page("c", "1"), page("d", "1")}},
	}
	got, st := MergeNewestWins(archives, 3)
	if len(got) != 3 || st.DroppedCap != 1 {
		t.Fatalf("got %d pages, dropped %d; want 3 and 1", len(got), st.DroppedCap)
	}
	if st.PerArchive["new"] != 2 || st.PerArchive["old"] != 1 {
		t.Errorf("a cap must cost the oldest pages: %v", st.PerArchive)
	}
}
