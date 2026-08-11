// bzip.go — bzip2 helpers for the CDX listing and WARC segment list files.
//
// Duplicated from linux-server/scripts/common-crawl/go/internal/ccutil's
// bzip2 helpers, not imported — this is a separate Go module, same reason
// the rest of this package's logic is a second copy of the CLI tools' (see
// pipeline.go's header comment). Go's stdlib compress/bzip2 can only
// decompress; there is no writer, so compression shells out to the
// well-tested `bzip2` binary. Decompression stays pure Go (no subprocess).
package pipeline

import (
	"bytes"
	"compress/bzip2"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// compressLinesBz runs lines through "bzip2 -9 -c" and returns the
// compressed bytes, one full block at a time. Every caller here already
// holds its records as a fully-built slice before writing (ListCDX per
// block, BuildWARCList's whole segment list), so buffering the compressed
// result in memory costs nothing extra over what was already buffered
// uncompressed.
func compressLinesBz(lines [][]byte) ([]byte, error) {
	cmd := exec.Command("bzip2", "-9", "-c")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("creating bzip2 stdin pipe: %w", err)
	}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting bzip2 subprocess (is it installed?): %w", err)
	}

	writeErrCh := make(chan error, 1)
	go func() {
		for _, line := range lines {
			if _, err := stdin.Write(line); err != nil {
				writeErrCh <- err
				stdin.Close()
				return
			}
			if _, err := stdin.Write([]byte("\n")); err != nil {
				writeErrCh <- err
				stdin.Close()
				return
			}
		}
		writeErrCh <- stdin.Close()
	}()

	writeErr := <-writeErrCh
	waitErr := cmd.Wait()
	if writeErr != nil {
		return nil, fmt.Errorf("writing to bzip2 stdin: %w", writeErr)
	}
	if waitErr != nil {
		return nil, fmt.Errorf("bzip2 subprocess: %w", waitErr)
	}
	return out.Bytes(), nil
}

// appendLinesBz compresses lines and appends the compressed bytes to path,
// truncating (creating) it first when truncate is true. Bzip2 streams are
// independently concatenable, so appending a fresh compressed block after an
// earlier one decompresses seamlessly as a single continuous stream — the
// same truncate-then-append shape the plain-text writeLines used, now over
// compressed blocks instead of raw lines.
func appendLinesBz(path string, lines [][]byte, truncate bool) error {
	compressed, err := compressLinesBz(lines)
	if err != nil {
		return err
	}

	flags := os.O_CREATE | os.O_WRONLY
	if truncate {
		flags |= os.O_TRUNC
	} else {
		flags |= os.O_APPEND
	}
	f, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = f.Write(compressed)
	return err
}

// writeSegmentsBz compresses segments and writes them to path atomically
// (temp file + rename), mirroring writeSegments' .part pattern for the
// plain-text form. Segments are always a single complete write, never
// appended to, so there is no truncate/append case here.
func writeSegmentsBz(path string, lines [][]byte) error {
	compressed, err := compressLinesBz(lines)
	if err != nil {
		return err
	}

	tmp := path + ".part"
	if err := os.WriteFile(tmp, compressed, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// bzipReadCloser adapts compress/bzip2's Reader (which has no Close) to
// io.ReadCloser, closing the underlying file.
type bzipReadCloser struct {
	io.Reader
	file *os.File
}

func (r *bzipReadCloser) Close() error {
	return r.file.Close()
}

// openJSONL opens plainPath's compressed sibling (plainPath+".bz2") if it
// exists, transparently decompressing via the standard library's bzip2
// reader, otherwise falls back to plainPath itself. Lets every reader accept
// either form without knowing which is on disk.
func openJSONL(plainPath string) (io.ReadCloser, error) {
	bzPath := plainPath + ".bz2"
	if f, err := os.Open(bzPath); err == nil {
		return &bzipReadCloser{Reader: bzip2.NewReader(f), file: f}, nil
	}
	return os.Open(plainPath)
}

// resolveJSONLPath returns plainPath+".bz2" if it exists, else plainPath if
// that exists, else an error — for callers that need the actual on-disk
// path (existence checks, log messages), not just a reader.
func resolveJSONLPath(plainPath string) (string, error) {
	bzPath := plainPath + ".bz2"
	if info, err := os.Stat(bzPath); err == nil && !info.IsDir() {
		return bzPath, nil
	}
	if info, err := os.Stat(plainPath); err == nil && !info.IsDir() {
		return plainPath, nil
	}
	return "", fmt.Errorf("neither %s nor %s exists", bzPath, plainPath)
}

// globJSONL finds every file matching pattern (a plain ".jsonl" glob like
// "page-*.jsonl"), plus their ".bz2"-compressed siblings, and returns
// plain-path-style names for each unique file — never both forms of the
// same file. Callers open each result with openJSONL.
func globJSONL(pattern string) ([]string, error) {
	plainMatches, err := filepath.Glob(pattern)
	if err != nil {
		return nil, err
	}
	bzMatches, err := filepath.Glob(pattern + ".bz2")
	if err != nil {
		return nil, err
	}

	seen := make(map[string]bool)
	var out []string
	for _, m := range plainMatches {
		if !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	for _, m := range bzMatches {
		plain := strings.TrimSuffix(m, ".bz2")
		if !seen[plain] {
			seen[plain] = true
			out = append(out, plain)
		}
	}
	sort.Strings(out)
	return out, nil
}
