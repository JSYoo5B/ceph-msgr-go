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

// RunsCeph reports whether the fixture's cluster runs this release or a later one.
// Without a cluster it reports false.
func RunsCeph(number uint8) bool {
	r, err := readRelease()
	return err == nil && r.Number >= number
}

// NeedsCeph skips a test that others start, such as one in a suite, on a cluster
// older than this release. It is the first statement of the test, with the reason
// beside it. .github/scripts/tests.py reads it there to refuse the test by name on
// such a release, and tells its skip from every other one by this message. A test
// with clusters of its own declares since=<release> on their //ceph: lines.
func NeedsCeph(t testing.TB, number uint8) {
	t.Helper()
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		return // no cluster: the test skips itself
	}
	if r := FixtureRelease(t); r.Number < number {
		t.Skipf("%s needs Ceph %d, and the cluster runs %s", t.Name(), number, r.Version)
	}
}

// FixtureSource reports whether a control receipt names the selected source commit.
func FixtureSource(commit string) bool {
	r, err := readRelease()
	return err == nil && r.Commit == commit
}
