// outlinks.go - pull the absolute http(s) links out of an HTML page.
package pipeline

import (
	"net/url"
	"strings"

	xhtml "golang.org/x/net/html"
)

// extractOutlinks returns up to limit distinct absolute http/https links found in
// <a href> tags of doc, in page order. Relative links are resolved against
// pageURL, fragments are dropped, and a <base href> is honoured.
func extractOutlinks(doc, pageURL string, limit int) []string {
	base, err := url.Parse(pageURL)
	if err != nil {
		return nil
	}
	root, err := xhtml.Parse(strings.NewReader(doc))
	if err != nil {
		return nil
	}

	var out []string
	seen := make(map[string]bool)

	var walk func(n *xhtml.Node)
	walk = func(n *xhtml.Node) {
		if limit > 0 && len(out) >= limit {
			return
		}
		if n.Type == xhtml.ElementNode {
			switch n.Data {
			case "base":
				for _, a := range n.Attr {
					if a.Key == "href" {
						if b, err := base.Parse(strings.TrimSpace(a.Val)); err == nil {
							base = b
						}
					}
				}
			case "a":
				for _, a := range n.Attr {
					if a.Key != "href" {
						continue
					}
					u, err := base.Parse(strings.TrimSpace(a.Val))
					if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
						break
					}
					u.Fragment = ""
					s := u.String()
					if !seen[s] {
						seen[s] = true
						out = append(out, s)
					}
					break
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(root)
	return out
}
