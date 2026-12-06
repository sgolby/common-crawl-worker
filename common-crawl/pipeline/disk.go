// disk.go — disk free-space check used before and during WARC downloads.
// CheckDisk itself is per platform: disk_df.go and disk_windows.go.
package pipeline

// MinFreeGB is the minimum free space required before
// downloads are allowed to start or continue.
const MinFreeGB = 5

// DiskStats holds the result of a single disk check.
type DiskStats struct {
	// Full is true when a checked drive or partition has less than MinFreeGB free.
	Full bool
	// Status is a short summary for the worker health card,
	// e.g. "/ 85% /var 72%". On Windows e.g. "C: 85%".
	Status string
}
