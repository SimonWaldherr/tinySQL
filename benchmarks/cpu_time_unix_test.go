//go:build darwin || linux

package benchmarks

import "golang.org/x/sys/unix"

// Sum user and kernel CPU time across all threads. The Go benchmark timer
// independently reports elapsed time, which includes scheduling delays.
func benchmarkCPUTime() int64 {
	var usage unix.Rusage
	if unix.Getrusage(unix.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	return usage.Utime.Nano() + usage.Stime.Nano()
}
