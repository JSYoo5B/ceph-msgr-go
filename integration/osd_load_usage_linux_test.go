package integration_test

import (
	"bufio"
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
)

// processCPU is the user and system time of this process alone. The Ceph
// daemons and native clients run in other processes and are not in it.
func processCPU() (float64, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, err
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9, nil
}

// processMemory is the resident set now and its peak since process start.
func processMemory() (current, peak uint64, err error) {
	file, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, 0, err
	}
	defer cleanuptest.Close(file)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 3 || fields[2] != "kB" || (fields[0] != "VmRSS:" && fields[0] != "VmHWM:") {
			continue
		}
		kib, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, 0, err
		}
		if fields[0] == "VmRSS:" {
			current = kib << 10
		} else {
			peak = kib << 10
		}
	}
	if current == 0 || peak == 0 {
		return 0, 0, errors.Join(scanner.Err(), errors.New("no VmRSS or VmHWM in /proc/self/status"))
	}
	return current, peak, nil
}
