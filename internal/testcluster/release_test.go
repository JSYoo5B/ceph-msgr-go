package testcluster

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// NeedsCeph skips only on an earlier release, and leaves a test without a
// cluster to its own checks.
func TestNeedsCeph(t *testing.T) {
	dir := t.TempDir()
	release := `{"Family":"squid","Number":19,"Version":"19.2.8","Commit":"` + strings.Repeat("a", 40) + `","Image":"image"}`
	if err := os.WriteFile(filepath.Join(dir, "ceph-release.json"), []byte(release), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, dir string
		number    uint8
		skips     bool
	}{{"later", dir, 20, true}, {"same", dir, 19, false}, {"earlier", dir, 18, false}, {"no cluster", "", 20, false}} {
		t.Setenv("CEPH_MSGR_CONTROL_DIR", tc.dir)
		skipped := false
		t.Run(tc.name, func(t *testing.T) {
			defer func() { skipped = t.Skipped() }()
			NeedsCeph(t, tc.number)
		})
		if skipped != tc.skips {
			t.Errorf("%s: skipped %t, want %t", tc.name, skipped, tc.skips)
		}
	}
}

func TestUnreadableLiveReleaseCannotChooseAnOlderBranch(t *testing.T) {
	t.Setenv("CEPH_MSGR_CONTROL_DIR", t.TempDir())
	for name, check := range map[string]func() bool{"version": func() bool { return RunsCeph(19) }, "receipt": func() bool { return FixtureSource("missing") }} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("missing live release was accepted")
				}
			}()
			check()
		})
	}
}
