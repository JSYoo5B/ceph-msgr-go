package integration_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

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
