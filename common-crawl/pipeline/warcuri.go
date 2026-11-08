// warcuri.go - read just the WARC-Target-URI of a downloaded segment file.
package pipeline

import (
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"strings"
)

// warcHeaderPeek is how much of the decompressed record is read. WARC headers
// are well under 1 KB; 8 KB leaves room for long URIs.
const warcHeaderPeek = 8192

// WARCTargetURI returns the WARC-Target-URI of the record in a segment file
// (<host>/<crawl>/*.warc.gz) without decompressing the page body. Returns ""
// when the file has no such header.
func WARCTargetURI(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	zr, err := gzip.NewReader(f)
	if err != nil {
		return "", err
	}
	defer zr.Close()

	buf := make([]byte, warcHeaderPeek)
	n, err := io.ReadFull(zr, buf)
	if n == 0 && err != nil {
		return "", err
	}
	head := buf[:n]
	if i := bytes.Index(head, []byte("\r\n\r\n")); i >= 0 {
		head = head[:i]
	}
	for _, line := range strings.Split(string(head), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.EqualFold(strings.TrimSpace(k), "WARC-Target-URI") {
			return strings.TrimSpace(v), nil
		}
	}
	return "", nil
}
