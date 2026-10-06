// warc.go — minimal WARC record parsing.
//
// Port of cmd/cc-warc-to-solr/warc.go. Dependency-free (stdlib gzip only),
// targeting the mini segment files produced by the Range downloads in
// download.go — each holds a single WARC record, not a full multi-gigabyte
// archive, which is what makes this much simpler than a general WARC reader.
package pipeline

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"strings"
)

// maxUncompressedBytes guards against a decompression bomb in a segment.
const maxUncompressedBytes = 32_000_000

func parseHeadersBlock(block []byte) map[string]string {
	out := make(map[string]string)
	for _, rawLine := range splitLines(block) {
		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 {
			continue
		}
		idx := bytes.IndexByte(line, ':')
		if idx == -1 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(string(line[:idx])))
		val := strings.TrimSpace(string(line[idx+1:]))
		if key != "" {
			out[key] = val
		}
	}
	return out
}

// splitLines splits on "\n", trimming a trailing "\r" from each line.
func splitLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	for i := 0; i < len(data); i++ {
		if data[i] == '\n' {
			end := i
			if end > start && data[end-1] == '\r' {
				end--
			}
			lines = append(lines, data[start:end])
			start = i + 1
		}
	}
	if start < len(data) {
		lines = append(lines, data[start:])
	}
	return lines
}

func splitOnceDoubleCRLF(data []byte) (head, rest []byte, ok bool) {
	if i := bytes.Index(data, []byte("\r\n\r\n")); i != -1 {
		return data[:i], data[i+4:], true
	}
	if j := bytes.Index(data, []byte("\n\n")); j != -1 {
		return data[:j], data[j+2:], true
	}
	return nil, nil, false
}

func readGzAll(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	data, err := io.ReadAll(io.LimitReader(gz, maxUncompressedBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxUncompressedBytes {
		return nil, fmt.Errorf("%s: uncompressed data exceeds the %d byte cap", path, maxUncompressedBytes)
	}
	return data, nil
}

// extractHTMLFromWARCSegment returns the target URL and HTML body if the
// segment holds an HTML HTTP response. ok=false with a nil error means the
// segment was readable but is not HTML (a redirect, an image, a revisit
// record) — a normal outcome, not a failure.
// warcDate is the WARC-Date header (fetch time); lastModified is the HTTP
// Last-Modified response header. Both may be empty strings.
func extractHTMLFromWARCSegment(path string) (targetURL string, htmlBytes []byte, contentType, warcDate, lastModified string, ok bool, err error) {
	return extractWARCSegment(path, false)
}

// isFeedContentType reports whether a Content-Type header names an RSS or Atom
// feed. Feeds served as plain application/xml or text/xml are not matched: that
// type is shared with sitemaps and every other XML file, and the CDX stage
// cannot tell them apart.
func isFeedContentType(contentType string) bool {
	ct := strings.ToLower(contentType)
	return strings.Contains(ct, "rss+xml") || strings.Contains(ct, "atom+xml")
}

// isIngestMime reports whether a CDX mime value is a page type the ingest
// pipeline can index: HTML, or an RSS or Atom feed.
func isIngestMime(mime string) bool {
	return strings.Contains(strings.ToLower(mime), "text/html") || isFeedContentType(mime)
}

// extractWARCSegment is extractHTMLFromWARCSegment with an option to also accept
// RSS and Atom feed responses. The returned body is then the feed XML, and the
// caller tells the two apart with isFeedContentType on contentType.
func extractWARCSegment(path string, allowFeeds bool) (targetURL string, htmlBytes []byte, contentType, warcDate, lastModified string, ok bool, err error) {
	raw, err := readGzAll(path)
	if err != nil {
		return "", nil, "", "", "", false, err
	}

	start := bytes.Index(raw, []byte("WARC/1.0"))
	if start == -1 {
		start = bytes.Index(raw, []byte("WARC/1.1"))
	}
	if start == -1 {
		return "", nil, "", "", "", false, nil
	}
	raw = raw[start:]

	warcHeaderBlock, rest, split := splitOnceDoubleCRLF(raw)
	if !split {
		return "", nil, "", "", "", false, nil
	}
	warcHeaders := parseHeadersBlock(warcHeaderBlock)

	warcType := strings.ToLower(warcHeaders["warc-type"])
	target := strings.TrimSpace(warcHeaders["warc-target-uri"])
	if target == "" {
		return "", nil, "", "", "", false, nil
	}
	if warcType != "" && warcType != "response" {
		return "", nil, "", "", "", false, nil
	}
	warcDate = warcHeaders["warc-date"]

	rest = bytes.TrimLeft(rest, "\r\n")

	httpHeaderBlock, httpBody, httpSplit := splitOnceDoubleCRLF(rest)
	if !httpSplit {
		return "", nil, "", "", "", false, nil
	}

	httpLines := splitLines(httpHeaderBlock)
	if len(httpLines) == 0 {
		return "", nil, "", "", "", false, nil
	}

	// Line 0 is the status line; the rest are headers.
	httpHeaders := parseHeadersBlock(bytes.Join(httpLines[1:], []byte("\n")))
	ct := httpHeaders["content-type"]
	if !strings.Contains(strings.ToLower(ct), "text/html") && !(allowFeeds && isFeedContentType(ct)) {
		return "", nil, "", "", "", false, nil
	}
	lastModified = httpHeaders["last-modified"]

	return target, httpBody, ct, warcDate, lastModified, true, nil
}
