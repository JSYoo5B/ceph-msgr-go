package testcluster

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// CephRelease identifies the fixture's selected daemon build.
type CephRelease struct {
	Family                 string
	Number                 uint8
	Version, Commit, Image string
}

// Names reports whether a VersionHook result belongs to this stable release line.
func (r CephRelease) Names(version, name string) bool {
	return name == r.Family && strings.HasPrefix(version, fmt.Sprintf("%d.2.", r.Number))
}

func readRelease() (CephRelease, error) {
	var r CephRelease
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" {
		return r, fmt.Errorf("missing fixture control directory")
	}
	data, err := os.ReadFile(filepath.Join(dir, "ceph-release.json"))
	if err != nil {
		return r, err
	}
	if json.Unmarshal(data, &r) != nil || r.Number == 0 || r.Family == "" || !r.Names(r.Version, r.Family) || len(r.Commit) != 40 || r.Image == "" {
		return r, fmt.Errorf("invalid fixture release")
	}
	return r, nil
}

// FixtureRelease returns the selected pin or fails the test on missing or incomplete metadata.
func FixtureRelease(t testing.TB) CephRelease {
	t.Helper()
	r, err := readRelease()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// FixtureSource reports whether a control receipt names the selected source commit.
func FixtureSource(commit string) bool {
	r, err := readRelease()
	return err == nil && r.Commit == commit
}
