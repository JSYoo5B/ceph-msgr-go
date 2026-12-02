//go:build !linux

package integration_test

import "errors"

// The native soak runs on Linux; elsewhere the host reads report an error
// and the capacity floors do not apply.
func hostDisk(string) (uint64, uint64, error) {
	return 0, 0, errors.New("host disk is read on Linux only")
}

func hostMemoryAvailable() (uint64, error) {
	return 0, errors.New("host memory is read on Linux only")
}
