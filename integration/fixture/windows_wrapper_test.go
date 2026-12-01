package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// wrapperEnvironment runs the environment block of integration/windows-fixture.sh
// (its pinned image, the loop that unsets inherited CEPH_MSGR_ variables and
// its exports) under a parent environment polluted with fixture inputs of
// other clusters, and returns the CEPH_MSGR_ variables the controller would
// inherit, as "NAME=value" entries.
func wrapperEnvironment(t *testing.T, script string) []string {
	t.Helper()
	lines := strings.Split(strings.ReplaceAll(script, "\r\n", "\n"), "\n")
	var block []string
	for _, line := range lines {
		if strings.HasPrefix(line, "image=") {
			block = append(block, line)
		}
	}
	start := slices.IndexFunc(lines, func(line string) bool { return strings.HasPrefix(line, "for name in $(env ") })
	end := -1
	for i := start; start >= 0 && i < len(lines); i++ {
		if strings.HasPrefix(lines[i], "export ") {
			end = i
		}
	}
	if len(block) != 1 || start < 0 || end < start {
		t.Fatalf("windows-fixture.sh no longer has one image line and an unset loop followed by exports")
	}
	block = append(block, lines[start:end+1]...)
	block = append(block, "env")
	shell, err := exec.LookPath("sh")
	if err != nil {
		if runtime.GOOS == "windows" {
			t.Skip("the wrapper runs inside WSL; no sh on this Windows PATH")
		}
		t.Fatal(err)
	}
	cmd := exec.Command(shell, "-eu", "-c", strings.Join(block, "\n"))
	cmd.Env = append(os.Environ(), "CEPH_MSGR_TEST_MODE_REJECTION=mgr", "CEPH_MSGR_TEST_CONNECTION_MODE=crc",
		"CEPH_MSGR_TEST_UNREAD_BY_ANY_INPUT=1", "CEPH_MSGR_MONITORS=192.0.2.10:3300")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("the wrapper's environment block failed: %v", err)
	}
	var env []string
	for _, line := range strings.Split(strings.ReplaceAll(string(out), "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "CEPH_MSGR_") {
			env = append(env, line)
		}
	}
	slices.Sort(env)
	return env
}

// The Windows wrapper hands its controller exactly the environment the real
// fixture admission accepts: every CEPH_MSGR_TEST_ name it exports is a
// fixture input, and nothing inherited survives.
func TestWindowsWrapperEnvironmentIsAdmittedByTheFixture(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "windows-fixture.sh"))
	if err != nil {
		t.Fatal(err)
	}
	env := wrapperEnvironment(t, string(script))
	p, err := loadEnvironmentProfile(env)
	if err != nil {
		t.Fatalf("the fixture refuses the Windows wrapper's environment: %v", err)
	}
	var names []string
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		names = append(names, name)
	}
	want := []string{"CEPH_MSGR_TEST_CONNECTION_MODE", "CEPH_MSGR_TEST_IMAGE", "CEPH_MSGR_TEST_IP_FAMILY",
		"CEPH_MSGR_TEST_KEY_TYPE", "CEPH_MSGR_TEST_MGR_COUNT", "CEPH_MSGR_TEST_RUNTIME", "CEPH_MSGR_TEST_SERVICE_CIPHER"}
	if !slices.Equal(names, want) {
		t.Fatalf("the wrapper exports %v, want %v", names, want)
	}
	if p.runtime != "host" || p.keyType != "aes256k" || p.serviceCipher != "aes256k" || p.ipFamily != "4" ||
		p.mgrCount != "2" || p.connectionMode != "secure" || p.modeRejection != "" ||
		!strings.HasPrefix(p.image, "quay.io/ceph/ceph:v20.2.4@sha256:") {
		t.Fatalf("the Windows wrapper's profile is %+v", p)
	}
}
