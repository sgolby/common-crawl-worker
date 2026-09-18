//go:build linux

// cpucheck_linux.go — per-core CPU utilisation sampler for the worker status.
//
// Reads /proc/stat twice with a short gap and converts the delta into integer
// percentages.  If the machine has more than 4 logical CPUs the per-core
// values are condensed into at most 4 evenly-sized groups (averaged), so the
// status line stays readable regardless of core count.
package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const cpuCheckInterval = 5 * time.Second
const cpuSampleGap = 200 * time.Millisecond
const cpuMaxBars = 4

type cpuSample struct {
	user, nice, system, idle, iowait, irq, softirq, steal uint64
}

func (s cpuSample) total() uint64 {
	return s.user + s.nice + s.system + s.idle + s.iowait + s.irq + s.softirq + s.steal
}

func (s cpuSample) busy() uint64 {
	return s.user + s.nice + s.system + s.irq + s.softirq + s.steal
}

// readCPUSamples reads all "cpuN" lines from /proc/stat (skipping the "cpu"
// aggregate line) and returns one sample per logical CPU.
func readCPUSamples() ([]cpuSample, error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var samples []cpuSample
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "cpu") {
			break
		}
		fields := strings.Fields(line)
		// "cpu " (aggregate) vs "cpu0 " (per-core)
		if fields[0] == "cpu" {
			continue
		}
		if len(fields) < 8 {
			continue
		}
		parse := func(i int) uint64 {
			v, _ := strconv.ParseUint(fields[i], 10, 64)
			return v
		}
		samples = append(samples, cpuSample{
			user:    parse(1),
			nice:    parse(2),
			system:  parse(3),
			idle:    parse(4),
			iowait:  parse(5),
			irq:     parse(6),
			softirq: parse(7),
			steal:   parse(8),
		})
	}
	return samples, sc.Err()
}

// sampleCPU takes two /proc/stat readings separated by cpuSampleGap and
// returns per-core integer percentages (0-100).
func sampleCPU() ([]int, error) {
	before, err := readCPUSamples()
	if err != nil || len(before) == 0 {
		return nil, err
	}
	time.Sleep(cpuSampleGap)
	after, err := readCPUSamples()
	if err != nil {
		return nil, err
	}
	n := len(before)
	if len(after) < n {
		n = len(after)
	}

	perCore := make([]int, n)
	for i := 0; i < n; i++ {
		totalDelta := after[i].total() - before[i].total()
		busyDelta := after[i].busy() - before[i].busy()
		if totalDelta == 0 {
			perCore[i] = 0
		} else {
			perCore[i] = int(busyDelta * 100 / totalDelta)
		}
	}

	if n <= cpuMaxBars {
		return perCore, nil
	}

	// Condense into cpuMaxBars groups by averaging.
	groups := make([]int, cpuMaxBars)
	for g := 0; g < cpuMaxBars; g++ {
		start := g * n / cpuMaxBars
		end := (g + 1) * n / cpuMaxBars
		sum := 0
		for _, v := range perCore[start:end] {
			sum += v
		}
		groups[g] = sum / (end - start)
	}
	return groups, nil
}

// cpuStatusString converts a slice of per-core (or grouped) percentages into
// a compact display string, e.g. "12% 45% 8% 91%".
func cpuStatusString(pcts []int) string {
	if len(pcts) == 0 {
		return ""
	}
	parts := make([]string, len(pcts))
	for i, v := range pcts {
		parts[i] = fmt.Sprintf("%d%%", v)
	}
	return strings.Join(parts, " ")
}

// runCPUCheck samples CPU utilisation every cpuCheckInterval and stores the
// result in w.cpuStatus (guarded by w.mu).
func (c *worker) runCPUCheck(ctx context.Context) {
	sample := func() {
		pcts, err := sampleCPU()
		if err != nil {
			c.logger.Printf("cpu check: %v", err)
			return
		}
		c.mu.Lock()
		c.cpuStatus = pcts
		c.mu.Unlock()
	}
	sample()

	ticker := time.NewTicker(cpuCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sample()
		}
	}
}
