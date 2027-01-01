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
	if json.Unmarshal(data, &r) != nil || !r.valid() {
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

// These predicates also run in offline helpers without a testing.TB.
// A broken live fixture must never choose an older release branch.
func activeRelease() CephRelease {
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		return CephRelease{}
	}
	r, err := readRelease()
	if err != nil {
		panic(err)
	}
	return r
}

// RunsCeph reports whether the MONs run this release or a later one.
// Without a cluster it reports false.
func RunsCeph(number uint8) bool {
	return activeRelease().Number >= number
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
	return commit != "" && activeRelease().Commit == commit
}

// Releases identifies the builds observed on the daemon admin sockets and
// in the oracle container, and the release floors read from the two maps.
type Releases struct {
	Daemons     map[string]CephRelease `json:"daemons"`
	Oracle      CephRelease            `json:"oracle"`
	MinimumMON  uint8                  `json:"min_mon_release"`
	RequiredOSD string                 `json:"require_osd_release"`
}

func (r CephRelease) valid() bool {
	return r.Number != 0 && r.Family != "" && r.Names(r.Version, r.Family) && len(r.Commit) == 40 && r.Image != ""
}

// ObservedReleases fails the test if the fixture did not record its peers.
func ObservedReleases(t testing.TB) Releases {
	t.Helper()
	var r Releases
	data, err := os.ReadFile(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "daemon-releases.json"))
	if err != nil || json.Unmarshal(data, &r) != nil || !r.Oracle.valid() || len(r.Daemons) == 0 || r.MinimumMON == 0 || r.RequiredOSD == "" {
		t.Fatalf("incomplete daemon release evidence: %v", err)
	}
	for name, pin := range r.Daemons {
		if !pin.valid() {
			t.Fatalf("invalid release of %s", name)
		}
	}
	return r
}

// ReleaseOf returns the observed build of a named daemon, the oracle,
// or a role whose daemons all run the same build. Missing or ambiguous
// observations fail the test.
func ReleaseOf(t testing.TB, name string) CephRelease {
	t.Helper()
	r := ObservedReleases(t)
	if name == "oracle" {
		return r.Oracle
	}
	if v, ok := r.Daemons[name]; ok {
		return v
	}
	var found CephRelease
	for peer, v := range r.Daemons {
		if strings.HasPrefix(peer, name+".") {
			if found.Number != 0 && found != v {
				t.Fatalf("name a daemon of mixed role %s", name)
			}
			found = v
		}
	}
	if found.Number == 0 {
		t.Fatalf("no observed release for %s", name)
	}
	return found
}
