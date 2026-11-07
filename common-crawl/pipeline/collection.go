// collection.go - building blocks for the collection job type.
//
// A collection takes one seed URL. Either it collects the whole domain from the
// archives (collectiondomain.go), or, for a domain too large for that, it reads
// the seed page's outlinks, keeps the ones on the same registrable domain, and
// resolves each against the newest Common Crawl archives that hold a usable
// capture (collectionbatch.go). This file holds the pieces shared by both:
// the outcomes, the outlink filter, and the Common Crawl key rules.
//
// No database access lives here. The runner in cmd/common-crawl-worker owns the
// common_crawl_collection* tables.
package pipeline

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"golang.org/x/net/publicsuffix"

	"gosearchtools/shared/outlinkspicker"
)

// Outcomes a lookup can end in. They match common_crawl_collection_url.outcome.
const (
	CollectionResolved = "resolved"
	CollectionNotInCC  = "not_in_cc"
	CollectionRedirect = "redirect"
	CollectionGone     = "gone"
)

// ResolvedURL is the result of looking one URL up across archives.
type ResolvedURL struct {
	Outcome string  // CollectionResolved, CollectionNotInCC, CollectionRedirect or CollectionGone
	CrawlID string  // archive the capture was taken from (CollectionResolved only)
	Segment Segment // WARC byte range of that capture (CollectionResolved only)
	Status  int     // HTTP status when a non-200 record decided the outcome
	Detail  string  // short reason shown on the Admin detail page

	// RedirectTo is the target a redirect record named, when it named one.
	RedirectTo string
}

// SeedOutlinks reads the downloaded seed segment at path and returns the page's
// own URL and up to limit absolute outlinks, in page order.
func SeedOutlinks(path string, limit int) (pageURL string, links []string, err error) {
	targetURL, htmlBytes, _, _, _, ok, err := extractHTMLFromWARCSegment(path)
	if err != nil {
		return "", nil, fmt.Errorf("reading %s: %w", path, err)
	}
	if !ok {
		return "", nil, fmt.Errorf("the seed capture is not an HTML response")
	}
	return targetURL, extractOutlinksWithJSON(string(htmlBytes), targetURL, limit), nil
}

// SeedPickedOutlinks reads the downloaded seed segment at path and returns up to
// max of its same-site links, best first (nav over footer, shallow paths over
// deep, junk dropped). Read-only: the seed's own outlinks in Solr are untouched.
func SeedPickedOutlinks(path string, max int) ([]string, error) {
	targetURL, htmlBytes, _, _, _, ok, err := extractHTMLFromWARCSegment(path)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", path, err)
	}
	if !ok {
		return nil, fmt.Errorf("the seed capture is not an HTML response")
	}
	return outlinkspicker.Pick(targetURL, string(htmlBytes), max), nil
}

// PrioritizeOutlinks returns at most max URLs from all: those in picked first, in
// picked order, then the rest of all in page order to fill the cap. A picked URL
// not in all (filtered out by the collection's domain rule) is ignored.
func PrioritizeOutlinks(all, picked []string, max int) []string {
	if max <= 0 || len(all) <= max {
		return all
	}
	inAll := make(map[string]string, len(all))
	for _, l := range all {
		inAll[normalizeSingleURL(l)] = l
	}
	out := make([]string, 0, max)
	used := make(map[string]bool, max)
	for _, p := range picked {
		k := normalizeSingleURL(p)
		l, ok := inAll[k]
		if !ok || used[k] {
			continue
		}
		used[k] = true
		out = append(out, l)
		if len(out) >= max {
			return out
		}
	}
	for _, l := range all {
		k := normalizeSingleURL(l)
		if used[k] {
			continue
		}
		used[k] = true
		out = append(out, l)
		if len(out) >= max {
			break
		}
	}
	return out
}

// OutlinkFilter is the result of FilterOutlinks.
type OutlinkFilter struct {
	Kept          []string
	DroppedFilter int // other domain, unparseable, or a duplicate of one already kept
	DroppedCap    int // would have been kept, but the cap was reached
}

// FilterOutlinks applies the collection filter to links, in order:
//
//  1. same registrable domain as the seed (www.youtube.com and video.youtube.com
//     both count as youtube.com), when sameDomain is set
//  2. de-duplicate on the same normalised form the CDX lookup matches on,
//     dropping the seed itself
//  3. keep at most max URLs, in page order
func FilterOutlinks(seedURL string, links []string, sameDomain bool, max int) OutlinkFilter {
	var out OutlinkFilter

	seedDomain := registrableDomain(hostOf(seedURL))
	seen := map[string]bool{normalizeSingleURL(seedURL): true}

	for _, l := range links {
		host := hostOf(l)
		if host == "" {
			out.DroppedFilter++
			continue
		}
		if sameDomain && registrableDomain(host) != seedDomain {
			out.DroppedFilter++
			continue
		}
		key := normalizeSingleURL(l)
		if seen[key] {
			out.DroppedFilter++
			continue
		}
		seen[key] = true

		if max > 0 && len(out.Kept) >= max {
			out.DroppedCap++
			continue
		}
		out.Kept = append(out.Kept, l)
	}
	return out
}

func hostOf(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// registrableDomain returns the public-suffix-aware domain for host, so
// bbc.co.uk groups correctly. It falls back to the host itself for a name the
// public suffix list cannot place (an IP address, an internal name).
func registrableDomain(host string) string {
	if d, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
		return d
	}
	return host
}

func firstLineOf(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return strings.TrimSpace(s[:i])
	}
	return strings.TrimSpace(s)
}

// ---------------------------------------------------------------------------
// Common Crawl key rules
// ---------------------------------------------------------------------------

// surtKey builds the Common Crawl urlkey for rawURL: the host as reversed
// comma-separated labels with any leading www or wwwN removed and any port
// dropped, then ")", then the lower-cased path, then "?" and the query with its
// parameters sorted. It is used only to choose which CDX block to fetch, and the
// record is then confirmed by comparing normalised URLs, so a key that is a
// little off costs a missed lookup, never a wrong match.
//
// Checked against 25,398 real CDX records (urlkey_sample_test.go): all matched.
func surtKey(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return ""
	}
	host := strings.ToLower(wwwNumRe.ReplaceAllString(u.Hostname(), ""))
	labels := strings.Split(host, ".")
	for i, j := 0, len(labels)-1; i < j; i, j = i+1, j-1 {
		labels[i], labels[j] = labels[j], labels[i]
	}

	path := unescapeASCII(u.EscapedPath())
	if path == "" {
		path = "/"
	} else if path != "/" {
		path = strings.TrimSuffix(path, "/")
	}
	key := strings.Join(labels, ",") + ")" + path
	if u.RawQuery != "" {
		// Split on the raw "&" first: an escaped %26 inside a value must not
		// become a parameter boundary.
		params := strings.Split(u.RawQuery, "&")
		for i, p := range params {
			params[i] = unescapeASCII(p)
		}
		sort.Strings(params)
		key += "?" + strings.Join(params, "&")
	}
	return strings.ToLower(key)
}

// urlkeyOf returns the urlkey part of a cluster.idx or CDX key, which carries
// the capture timestamp after a space.
func urlkeyOf(key string) string {
	if i := strings.IndexByte(key, ' '); i >= 0 {
		return key[:i]
	}
	return key
}

// unescapeASCII decodes the %XX escapes that stand for printable ASCII, the way
// the Common Crawl canonicalizer does ("%28" becomes "(", "%2B" becomes "+"),
// and leaves everything else escaped: non-ASCII bytes stay as lower-case %xx,
// and an escaped % stays escaped.
func unescapeASCII(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, ok1 := unhex(s[i+1])
			lo, ok2 := unhex(s[i+2])
			if ok1 && ok2 {
				c := hi<<4 | lo
				if c >= 0x21 && c <= 0x7e && c != '%' {
					b.WriteByte(c)
					i += 2
					continue
				}
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func unhex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}
