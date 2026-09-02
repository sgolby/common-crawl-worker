// disk.go — disk free-space check used before and during WARC downloads.
package pipeline

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

// MinFreeGB is the minimum free space required on any ext4 partition before
// downloads are allowed to start or continue.
const MinFreeGB = 5

// DiskStats holds the result of a single disk check.
type DiskStats struct {
	// Full is true when any ext4 partition has less than MinFreeGB free.
	Full bool
	// Status is a short summary for the worker health card,
	// e.g. "/ 85% /var 72%". Empty when no ext4 partitions are found.
	Status string
}

// CheckDisk runs df -m -t ext4 and returns free-space information for ext4
// partitions. If any partition has fewer than MinFreeGB GB free, Full is true.
// An error from df is returned but does not set Full — an unreadable check
// must not permanently block downloads.
func CheckDisk() (DiskStats, error) {
	out, err := exec.Command("df", "-m", "-t", "ext4").Output()
	if err != nil {
		return DiskStats{}, fmt.Errorf("df: %w", err)
	}

	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	var ds DiskStats
	var statusParts []string
	const minFreeMB = MinFreeGB * 1024

	for _, line := range lines[1:] { // skip header line
		fields := strings.Fields(line)
		// df -m: Filesystem, 1M-blocks, Used, Available, Use%, Mounted on
		if len(fields) < 6 {
			continue
		}
		availStr := fields[3]
		usePct := fields[4]
		mount := fields[5]

		// /boot and its sub-mounts are intentionally small; never check them.
		if mount == "/boot" || strings.HasPrefix(mount, "/boot/") {
			continue
		}

		availMB, err := strconv.ParseInt(availStr, 10, 64)
		if err != nil {
			continue
		}

		if availMB < minFreeMB {
			ds.Full = true
		}

		// Show / and /var always; also any low partition.
		if mount == "/" || mount == "/var" || availMB < minFreeMB {
			statusParts = append(statusParts, mount+" "+usePct)
		}
	}

	ds.Status = strings.Join(statusParts, " ")
	return ds, nil
}