// wwwfallback.go - the "bare domain does not resolve, try www." rule, shared by
// the headless capture tool and the Nutch worker's DNS retry.
package pipeline

import (
	"net"
	"net/url"
	"strings"

	"golang.org/x/net/publicsuffix"
)

// WWWFallbackURL returns rawURL with "www." put on its host (scheme, path and query
// kept), or "" when the fallback does not apply: the host already has www., has a
// port, is an IP, or is a subdomain rather than the registered domain itself.
func WWWFallbackURL(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	if u.Port() != "" || strings.HasPrefix(host, "www.") || net.ParseIP(host) != nil {
		return ""
	}
	reg, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil || reg != host {
		return ""
	}
	u.Host = "www." + host
	return u.String()
}
