package integration_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// Ceph's wire result codes are negated Linux errno values, whatever the
// client's host. Go's syscall constants are the host's: on Windows
// syscall.EINTR lies in its APPLICATION_ERROR range, not at 4. A test that
// compares a Ceph reply with an errno uses these fixed values.
const (
	cephENOENT int32 = 2
	cephEINTR  int32 = 4
)

// hostErrnoAsWireResult matches a host syscall errno converted to an integer,
// the form a wire result comparison would take.
var hostErrnoAsWireResult = regexp.MustCompile(`\b(?:u?int(?:8|16|32|64)?)\(\s*syscall\.E[A-Z0-9]+\s*\)`)

// No Go source turns a host syscall errno into a number; comparing a host
// error with errors.Is (for a local socket error) stays allowed.
func TestCephWireResultsDoNotUseHostErrnos(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); path != root && (strings.HasPrefix(name, ".") || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for number, line := range strings.Split(string(data), "\n") {
			if hostErrnoAsWireResult.MatchString(line) {
				relative, _ := filepath.Rel(root, path)
				found = append(found, filepath.ToSlash(relative)+":"+strconv.Itoa(number+1))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Fatalf("host syscall errno used as a number (use the fixed Ceph errno): %s", strings.Join(found, ", "))
	}
}
