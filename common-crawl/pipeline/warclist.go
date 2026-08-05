// warclist.go — turn saved CDX listings into a WARC segment list.
//
// Port of cmd/warc-list-from-cdx. Purely local file processing; makes no
// network requests at all.
//
// Reads the page-*.jsonl files written by ListCDX and emits the unique set of
// (filename, offset, length) WARC segments needed to retrieve those captures,
// sorted by filename then offset so downloads walk each WARC file in order.
package pipeline

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// BuildWARCList scans the CDX listing for crawl + host and writes the segment
// list. outputPath may be empty, in which case the default warc-list.jsonl
// inside the CDX directory is used. Returns the segments written.
func BuildWARCList(ctx context.Context, cfg Config, lg Logger, crawl, target, outputPath string) ([]Segment, error) {
	host := NormalizeToDomain(target)
	if host == "" {
		return nil, fmt.Errorf("could not extract a hostname from %q", target)
	}

	cdxDir := cfg.CDXDir(crawl, host)
	if info, err := os.Stat(cdxDir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("no CDX listing at %s — the listing stage has not run for %s in %s",
			cdxDir, host, crawl)
	}

	segments, err := collectWARCSegments(ctx, cdxDir)
	if err != nil {
		return nil, err
	}

	if outputPath == "" {
		outputPath = filepath.Join(cdxDir, DefaultWarcListBasename)
	}
	if err := writeSegments(outputPath, segments); err != nil {
		return nil, fmt.Errorf("writing %s: %w", outputPath, err)
	}

	logf(lg, LevelInfo, StageWARCList, "%s unique WARC segment(s) written to %s",
		commaInt(len(segments)), outputPath)

	return segments, nil
}

// collectWARCSegments reads every page-*.jsonl under cdxDir and returns the
// unique segments. Malformed lines are skipped rather than fatal — a single bad
// record should not cost the whole listing.
func collectWARCSegments(ctx context.Context, cdxDir string) ([]Segment, error) {
	matches, err := filepath.Glob(filepath.Join(cdxDir, "page-*.jsonl"))
	if err != nil {
		return nil, fmt.Errorf("globbing %s: %w", cdxDir, err)
	}
	sort.Strings(matches)
	if len(matches) == 0 {
		return nil, fmt.Errorf("no CDX JSONL files under %s — run the listing stage first", cdxDir)
	}

	type key struct {
		filename  string
		offset    int64
		length    int64
		url       string
		timestamp string
	}
	seen := make(map[key]struct{})
	var segments []Segment

	for _, path := range matches {
		if err := checkCancelled(ctx); err != nil {
			return nil, err
		}

		f, err := os.Open(path)
		if err != nil {
			continue
		}

		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1024*1024), 10*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}

			var rec map[string]any
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				continue
			}

			filename, _ := rec["filename"].(string)
			offsetVal, offsetOK := rec["offset"]
			lengthVal, lengthOK := rec["length"]
			if filename == "" || !offsetOK || !lengthOK || offsetVal == nil || lengthVal == nil {
				continue
			}

			offset, ok1 := toInt64(offsetVal)
			length, ok2 := toInt64(lengthVal)
			if !ok1 || !ok2 {
				continue
			}

			u, _ := rec["url"].(string)
			ts, _ := rec["timestamp"].(string)

			k := key{filename, offset, length, u, ts}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}

			segments = append(segments, Segment{
				Filename:  filename,
				Offset:    offset,
				Length:    length,
				URL:       u,
				Timestamp: ts,
			})
		}
		f.Close()
	}

	sort.Slice(segments, func(i, j int) bool {
		if segments[i].Filename != segments[j].Filename {
			return segments[i].Filename < segments[j].Filename
		}
		return segments[i].Offset < segments[j].Offset
	})

	return segments, nil
}

// toInt64 accepts both JSON numbers and integer-bearing JSON strings: CDX
// records encode offset/length either way depending on the crawl.
func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64)
		if err != nil {
			return 0, false
		}
		return i, true
	default:
		return 0, false
	}
}

func writeSegments(path string, segments []Segment) error {
	tmp := path + ".part"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}

	w := bufio.NewWriter(f)
	for _, seg := range segments {
		data, err := json.Marshal(seg)
		if err != nil {
			f.Close()
			return err
		}
		if _, err := w.Write(data); err != nil {
			f.Close()
			return err
		}
		if err := w.WriteByte('\n'); err != nil {
			f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// LoadSegments reads a warc-list.jsonl file. Only filename, offset and length
// are required; url and timestamp are informational.
func LoadSegments(path string) ([]Segment, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var segments []Segment
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 10*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}

		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}

		filename, _ := rec["filename"].(string)
		offsetVal, offsetOK := rec["offset"]
		lengthVal, lengthOK := rec["length"]
		if filename == "" || !offsetOK || !lengthOK {
			continue
		}
		offset, ok1 := toInt64(offsetVal)
		length, ok2 := toInt64(lengthVal)
		if !ok1 || !ok2 {
			continue
		}

		u, _ := rec["url"].(string)
		ts, _ := rec["timestamp"].(string)

		segments = append(segments, Segment{
			Filename:  filename,
			Offset:    offset,
			Length:    length,
			URL:       u,
			Timestamp: ts,
		})
	}
	return segments, sc.Err()
}
