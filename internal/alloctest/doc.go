// Package alloctest measures process-wide allocations in serial tests.
// Concurrent goroutines add noise. Callers leave headroom for background
// work (typically tens of KiB) below the size of the unwanted copy and
// average repeated operations where the test permits repetition.
package alloctest

import "runtime"

// Bytes returns the average allocation over n positive repetitions of f.
func Bytes(n int, f func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range n {
		f()
	}
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) / uint64(n)
}
