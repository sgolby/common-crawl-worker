// disk_windows.go — free-space check for the Windows drive holding the downloads.
package pipeline

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

// CheckDisk reports the free space on the drive that holds dir. Full is true
// when less than MinFreeGB GB is available. An error does not set Full — an
// unreadable check must not permanently block downloads.
func CheckDisk(dir string) (DiskStats, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return DiskStats{}, fmt.Errorf("disk space: %w", err)
	}
	// The download folder may not exist yet, so ask about its nearest parent
	// that does.
	for {
		if _, err := os.Stat(abs); err == nil || filepath.Dir(abs) == abs {
			break
		}
		abs = filepath.Dir(abs)
	}
	path, err := windows.UTF16PtrFromString(abs)
	if err != nil {
		return DiskStats{}, fmt.Errorf("disk space of %s: %w", abs, err)
	}
	var avail, total, free uint64
	if err := windows.GetDiskFreeSpaceEx(path, &avail, &total, &free); err != nil {
		return DiskStats{}, fmt.Errorf("disk space of %s: %w", abs, err)
	}

	ds := DiskStats{Full: avail < MinFreeGB<<30}
	if total > 0 {
		ds.Status = fmt.Sprintf("%s %d%%", filepath.VolumeName(abs), (total-free)*100/total)
	}
	return ds, nil
}
