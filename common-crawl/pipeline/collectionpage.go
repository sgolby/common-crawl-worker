// collectionpage.go - per-archive check of whether one page is in Common Crawl.
//
// ResolveAll stops at the first archive that answers, which is right for a
// collection but hides which archives hold the page. CheckPage asks every
// archive it is given and reports each answer, using the same key-based lookup
// (block index in memory, one or two CDX blocks per archive).
package pipeline

import (
	"context"
	"errors"
)

// PageCapture is what one archive holds for one page.
type PageCapture struct {
	Crawl     string `json:"crawl"`
	Found     bool   `json:"found"`
	Status    string `json:"status,omitempty"`
	Mime      string `json:"mime,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
	Redirect  string `json:"redirect,omitempty"`
	URL       string `json:"url,omitempty"`
	Error     string `json:"error,omitempty"`
}

// CheckPage looks pageURL up in each crawl and returns one PageCapture per
// crawl, in the order given. An HTML 200 capture is preferred over any other
// capture. A crawl that cannot be read gets an Error rather than ending the
// check. Rate-limiting stops the check, with the remaining crawls marked.
func CheckPage(ctx context.Context, cfg Config, lg Logger, crawls []string, pageURL string) []PageCapture {
	out := make([]PageCapture, 0, len(crawls))
	for i, crawl := range crawls {
		pc := PageCapture{Crawl: crawl}
		if err := checkCancelled(ctx); err != nil {
			pc.Error = "cancelled"
			out = append(out, pc)
			break
		}

		found, _, err := lookupInArchive(ctx, cfg, lg, crawl, []string{pageURL})
		if err != nil {
			pc.Error = firstLineOf(err.Error())
			out = append(out, pc)
			if errors.Is(err, ErrRateLimited) {
				for _, rest := range crawls[i+1:] {
					out = append(out, PageCapture{Crawl: rest, Error: "skipped: rate-limited by Common Crawl"})
				}
				break
			}
			continue
		}

		lb := found[pageURL]
		var m *singleURLMatch
		switch {
		case lb != nil && lb.best200 != nil:
			m = lb.best200
		case lb != nil && lb.other != nil:
			m = lb.other
		}
		if m != nil {
			pc.Found = true
			pc.Status, pc.Mime, pc.Timestamp, pc.Redirect, pc.URL = m.status, m.mime, m.timestamp, m.redirect, m.recURL
		}
		out = append(out, pc)
	}
	return out
}
