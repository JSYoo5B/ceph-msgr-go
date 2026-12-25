//go:build !linux

package integration_test

import "errors"

// The native load runs on Linux. Elsewhere its process counters report an
// error, which fails a load that was requested there.
func processCPU() (float64, error) { return 0, errors.New("process CPU is read on Linux only") }

func processMemory() (uint64, uint64, error) {
	return 0, 0, errors.New("process memory is read on Linux only")
}
