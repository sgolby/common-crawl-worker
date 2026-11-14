//go:build linux

// cpucheck_linux.go - per-core CPU utilisation sampler for the worker status.
//
// Reads /proc/stat every cpuCheckInterval and converts the delta since the
// previous reading (a 5s average, not a short snapshot) into integer
// percentages.  If the machine has more than 4 logical CPUs the per-core
// values are condensed into at most 4 evenly-sized groups (averaged), so the
// status line stays readable regardless of core count.  The machine-wide
// figure feeds the claim gate (see updateCPUGate in main.go).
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

// readCPUSamples reads /proc/stat and returns the aggregate "cpu" line plus
// one sample per logical CPU.
func readCPUSamples() (agg cpuSample, cores []cpuSample, err error) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return agg, nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "cpu") {
			break
		}
		fields := strings.Fields(line)
		if len(fields) < 9 {
			continue
		}
		parse := func(i int) uint64 {
			v, _ := strconv.ParseUint(fields[i], 10, 64)
			return v
		}
		s := cpuSample{
			user:    parse(1),
			nice:    parse(2),
			system:  parse(3),
			idle:    parse(4),
			iowait:  parse(5),
			irq:     parse(6),
			softirq: parse(7),
			steal:   parse(8),
		}
		if fields[0] == "cpu" {
			agg = s
		} else {
			cores = append(cores, s)
		}
	}
	return agg, cores, sc.Err()
}

func samplePct(before, after cpuSample) int {
	totalDelta := after.total() - before.total()
	if totalDelta == 0 {
		return 0
	}
	return int((after.busy() - before.busy()) * 100 / totalDelta)
}

// cpuSampler keeps the previous /proc/stat reading so each result is the
// average over the whole interval since the last call.
type cpuSampler struct {
	prevAgg   cpuSample
	prevCores []cpuSample
	have      bool
}

// sample returns per-core percentages (condensed to at most cpuMaxBars groups)
// and the overall machine percentage, averaged since the previous call. The
// first call takes a short baseline gap.
func (s *cpuSampler) sample() (groups []int, overall int, err error) {
	if !s.have {
		s.prevAgg, s.prevCores, err = readCPUSamples()
		if err != nil || len(s.prevCores) == 0 {
			return nil, 0, err
		}
		s.have = true
		time.Sleep(cpuSampleGap)
	}
	agg, cores, err := readCPUSamples()
	if err != nil {
		return nil, 0, err
	}
	n := len(s.prevCores)
	if len(cores) < n {
		n = len(cores)
	}
	perCore := make([]int, n)
	for i := 0; i < n; i++ {
		perCore[i] = samplePct(s.prevCores[i], cores[i])
	}
	overall = samplePct(s.prevAgg, agg)
	s.prevAgg, s.prevCores = agg, cores

	if n <= cpuMaxBars {
		return perCore, overall, nil
	}
	groups = make([]int, cpuMaxBars)
	for g := 0; g < cpuMaxBars; g++ {
		start := g * n / cpuMaxBars
		end := (g + 1) * n / cpuMaxBars
		sum := 0
		for _, v := range perCore[start:end] {
			sum += v
		}
		groups[g] = sum / (end - start)
	}
	return groups, overall, nil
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

// readLoadAvg returns the 1-minute load average from /proc/loadavg.
func readLoadAvg() (float64, error) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(data))
	if len(fields) == 0 {
		return 0, fmt.Errorf("/proc/loadavg is empty")
	}
	return strconv.ParseFloat(fields[0], 64)
}

// readMemMB returns used and total RAM in MB from /proc/meminfo. Used is
// MemTotal minus MemAvailable, so reclaimable page cache does not count.
func readMemMB() (usedMB, totalMB uint64, err error) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	var totalKB, availKB uint64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			totalKB, _ = strconv.ParseUint(fields[1], 10, 64)
		case "MemAvailable:":
			availKB, _ = strconv.ParseUint(fields[1], 10, 64)
		}
	}
	if err := sc.Err(); err != nil {
		return 0, 0, err
	}
	if totalKB == 0 || availKB == 0 || availKB > totalKB {
		return 0, 0, fmt.Errorf("/proc/meminfo: MemTotal %d kB, MemAvailable %d kB", totalKB, availKB)
	}
	return (totalKB - availKB) / 1024, totalKB / 1024, nil
}

// runCPUCheck samples CPU utilisation, load average and RAM every
// cpuCheckInterval and stores the results on the worker (guarded by c.mu).
func (c *worker) runCPUCheck(ctx context.Context) {
	var sampler cpuSampler
	sample := func() {
		pcts, overall, err := sampler.sample()
		if err != nil {
			c.logger.Printf("cpu check: %v", err)
			return
		}
		load, loadErr := readLoadAvg()
		if loadErr != nil {
			c.logger.Printf("load check: %v", loadErr)
		}
		memUsed, memTotal, memErr := readMemMB()
		if memErr != nil {
			c.logger.Printf("memory check: %v", memErr)
		}
		c.mu.Lock()
		c.cpuStatus = pcts
		if loadErr == nil {
			c.loadAvg = load
		}
		if memErr == nil {
			c.memUsedMB, c.memTotalMB = memUsed, memTotal
		}
		c.mu.Unlock()
		c.updateCPUGate(overall)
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
