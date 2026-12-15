package integration_test

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"bufio"
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// hostDisk is the free and total space of the filesystem holding path. In a
// container runtime the control directory is the runner's bind-mounted
// directory, so this is the host filesystem, not the container's.
func hostDisk(path string) (free, total uint64, err error) {
	if path == "" {
		return 0, 0, errors.New("no control directory")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(path, &fs); err != nil {
		return 0, 0, err
	}
	return fs.Bavail * uint64(fs.Bsize), fs.Blocks * uint64(fs.Bsize), nil
}

// hostMemoryAvailable is MemAvailable of /proc/meminfo, which a container
// shares with its host kernel.
func hostMemoryAvailable() (uint64, error) {
	file, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, err
	}
	defer cleanuptest.Close(file)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 3 && fields[0] == "MemAvailable:" && fields[2] == "kB" {
			kib, err := strconv.ParseUint(fields[1], 10, 64)
			return kib << 10, err
		}
	}
	return 0, errors.Join(scanner.Err(), errors.New("no MemAvailable in /proc/meminfo"))
}
