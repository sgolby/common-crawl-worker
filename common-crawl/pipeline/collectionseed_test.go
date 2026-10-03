// collectionseed_test.go - the seed lookup must follow recorded redirects, stop
// on loops, and not follow forever.
package pipeline

import (
	"fmt"
	"testing"
)

func fakeResolver(steps map[string]ResolvedURL, calls *[]string) func(string) (ResolvedURL, error) {
	return func(u string) (ResolvedURL, error) {
		*calls = append(*calls, u)
		if r, ok := steps[u]; ok {
			return r, nil
		}
		return ResolvedURL{Outcome: CollectionNotInCC}, nil
	}
}

func TestResolveSeedFollowsRedirect(t *testing.T) {
	var calls []string
	steps := map[string]ResolvedURL{
		"http://example.org/":          {Outcome: CollectionRedirect, Status: 301, RedirectTo: "https://www.example.org/home"},
		"https://www.example.org/home": {Outcome: CollectionResolved, CrawlID: "CC-MAIN-2026-39"},
	}
	got, err := resolveSeedWith("http://example.org/", fakeResolver(steps, &calls))
	if err != nil {
		t.Fatal(err)
	}
	if got.Outcome != CollectionResolved || got.CrawlID != "CC-MAIN-2026-39" {
		t.Fatalf("expected the redirect target to resolve, got %+v", got)
	}
	if len(calls) != 2 {
		t.Fatalf("expected 2 lookups, got %v", calls)
	}
}

func TestResolveSeedStopsOnLoop(t *testing.T) {
	var calls []string
	steps := map[string]ResolvedURL{
		"https://a.example.org/x": {Outcome: CollectionRedirect, RedirectTo: "https://b.example.org/x"},
		"https://b.example.org/x": {Outcome: CollectionRedirect, RedirectTo: "https://a.example.org/x"},
	}
	got, err := resolveSeedWith("https://a.example.org/x", fakeResolver(steps, &calls))
	if err != nil {
		t.Fatal(err)
	}
	if got.Outcome != CollectionRedirect || got.Detail == "" {
		t.Fatalf("a loop must end as a redirect with a reason, got %+v", got)
	}
	if len(calls) > 3 {
		t.Fatalf("a loop must not be followed round again, got %d lookups", len(calls))
	}
}

func TestResolveSeedBoundsChains(t *testing.T) {
	var calls []string
	steps := map[string]ResolvedURL{}
	for i := 0; i < 50; i++ {
		steps[fmt.Sprintf("https://example.org/%d", i)] = ResolvedURL{
			Outcome: CollectionRedirect, RedirectTo: fmt.Sprintf("https://example.org/%d", i+1)}
	}
	got, err := resolveSeedWith("https://example.org/0", fakeResolver(steps, &calls))
	if err != nil {
		t.Fatal(err)
	}
	if got.Outcome != CollectionRedirect || len(calls) > maxSeedRedirects+1 {
		t.Fatalf("expected the chain to stop after %d redirects, made %d lookups", maxSeedRedirects, len(calls))
	}
}

func TestResolveSeedNoRedirectTarget(t *testing.T) {
	var calls []string
	steps := map[string]ResolvedURL{"https://example.org/": {Outcome: CollectionRedirect, Status: 302}}
	got, _ := resolveSeedWith("https://example.org/", fakeResolver(steps, &calls))
	if got.Outcome != CollectionRedirect || len(calls) != 1 {
		t.Fatalf("a redirect with no target is final, got %+v after %d lookups", got, len(calls))
	}
}
