package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// wrapperEnvironment runs the environment block of integration/windows-fixture.sh
// (its pinned image, then the lines between its "# >>> fixture environment"
// and "# <<< fixture environment" markers: the loop that unsets inherited
// CEPH_MSGR_ variables, the exports of the case and its checks) for
// one case, under a parent environment polluted with fixture inputs
// of other clusters. It returns the CEPH_MSGR_ variables the controller
// would inherit, as sorted "NAME=value" entries, or the block's failure.
func wrapperEnvironment(t *testing.T, script, row string) ([]string, error) {
	t.Helper()
	lines := strings.Split(strings.ReplaceAll(script, "\r\n", "\n"), "\n")
	var block []string
	for _, line := range lines {
		if strings.HasPrefix(line, "image=") {
			block = append(block, line)
		}
	}
	start := slices.Index(lines, "# >>> fixture environment")
	end := slices.Index(lines, "# <<< fixture environment")
	if len(block) != 1 || start < 0 || end < start {
		t.Fatalf("windows-fixture.sh no longer has one image line and one marked environment block")
	}
	block = append(block, lines[start+1:end]...)
	block = append(block, "env")
	shell, err := exec.LookPath("sh")
	if err != nil {
		if runtime.GOOS == "windows" {
			t.Skip("the wrapper runs inside WSL; no sh on this Windows PATH")
		}
		t.Fatal(err)
	}
	project, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(shell, "-eu", "-c", strings.Join(block, "\n"))
	cmd.Env = append(os.Environ(), "project_root="+project, "test_case="+row,
		"CEPH_MSGR_TEST_MODE_REJECTION=mgr", "CEPH_MSGR_TEST_CONNECTION_MODE=crc",
		"CEPH_MSGR_TEST_UNREAD_BY_ANY_INPUT=1", "CEPH_MSGR_MONITORS=192.0.2.10:3300")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var env []string
	for _, line := range strings.Split(strings.ReplaceAll(string(out), "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "CEPH_MSGR_") {
			env = append(env, line)
		}
	}
	slices.Sort(env)
	return env, nil
}

// pythonOutput runs one of the repository's Python tools from the project root.
func pythonOutput(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), fixturePython(t), args...)
	cmd.Dir = filepath.Join("..", "..")
	cmd.Env = append(os.Environ(), "PYTHONDONTWRITEBYTECODE=1")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("python3 %v: %v: %s", args, err, stderr.String())
	}
	return string(out)
}

// outputLines splits a subprocess's text output into its lines. A Windows
// python3 ends each printed line with CRLF; only that line terminator is
// dropped, so every other byte of a line stays part of what is compared.
func outputLines(output []byte) []string {
	lines := []string{}
	scanner := bufio.NewScanner(bytes.NewReader(output))
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines
}

// forwardedEnvironment reads `tests.py env` output as sorted
// "NAME=value" entries; every line must export one CEPH_MSGR_ variable.
func forwardedEnvironment(output string) ([]string, error) {
	var env []string
	for _, line := range outputLines([]byte(output)) {
		if line == "" {
			continue
		}
		name, value, ok := strings.Cut(strings.TrimPrefix(line, "export "), "=")
		if !ok || !strings.HasPrefix(line, "export CEPH_MSGR_") {
			return nil, fmt.Errorf("tests.py env printed %q", line)
		}
		if value == "''" {
			value = ""
		}
		env = append(env, name+"="+strings.Trim(value, "'"))
	}
	slices.Sort(env)
	return env, nil
}

// The forwarded environment reads the same with either line terminator and
// still rejects a line that exports nothing or another variable.
func TestForwardedEnvironmentLines(t *testing.T) {
	want := []string{"CEPH_MSGR_TEST_MODE_REJECTION=", "CEPH_MSGR_TEST_RUNTIME=host"}
	for _, output := range []string{
		"export CEPH_MSGR_TEST_RUNTIME='host'\nexport CEPH_MSGR_TEST_MODE_REJECTION=''\n",
		"export CEPH_MSGR_TEST_RUNTIME='host'\r\nexport CEPH_MSGR_TEST_MODE_REJECTION=''\r\n",
	} {
		if got, err := forwardedEnvironment(output); err != nil || !slices.Equal(got, want) {
			t.Errorf("forwardedEnvironment(%q) = %q, %v; want %q", output, got, err, want)
		}
	}
	for _, output := range []string{"export PATH=/bin\r\n", "CEPH_MSGR_TEST_RUNTIME=host\r\n", "export CEPH_MSGR_TEST_RUNTIME\r\n"} {
		if got, err := forwardedEnvironment(output); err == nil {
			t.Errorf("forwardedEnvironment(%q) = %q, want a refusal", output, got)
		}
	}
	if got, err := forwardedEnvironment("export CEPH_MSGR_TEST_RUNTIME='host'\r\n"); err != nil || !slices.Equal(got, want[1:]) {
		t.Errorf("CRLF entry = %q, %v", got, err)
	}
	if got, _ := forwardedEnvironment("export CEPH_MSGR_TEST_RUNTIME='ho\rst'\r\n"); slices.Equal(got, want[1:]) {
		t.Errorf("a carriage return inside a value was dropped: %q", got)
	}
}

// windowsCases are the cases the Windows driver starts fixtures for.
func windowsCases(t *testing.T) []string {
	t.Helper()
	rows := outputLines([]byte(pythonOutput(t, filepath.Join("tools", "windows_interop.py"), "cases")))
	if len(rows) == 0 {
		t.Fatal("tools/windows_interop.py declares no case")
	}
	return rows
}

// The Windows wrapper hands its controller exactly the environment that each
// case of the Windows driver has on Linux (tests.py env), the real fixture
// admission accepts it, and nothing inherited survives.
func TestWindowsWrapperEnvironmentIsAdmittedByTheFixture(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "windows-fixture.sh"))
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range windowsCases(t) {
		t.Run(row, func(t *testing.T) {
			env, err := wrapperEnvironment(t, string(script), row)
			if err != nil {
				t.Fatalf("the wrapper refuses the case: %v", err)
			}
			want, err := forwardedEnvironment(pythonOutput(t, filepath.Join(".github", "scripts", "tests.py"), "env", row))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(env, want) {
				t.Fatalf("the wrapper exports %v, want the environment of the case %v", env, want)
			}
			p, err := loadEnvironmentProfile(env)
			if err != nil {
				t.Fatalf("the fixture refuses the Windows wrapper's environment: %v", err)
			}
			if p.runtime != "host" || p.ipFamily != "4" || p.modeRejection != "" ||
				p.image != profileDefaultImage {
				t.Fatalf("the Windows wrapper's profile is %+v", p)
			}
		})
	}
}

// The wrapper starts no fixture for a case the Windows relay cannot serve:
// another runtime, IPv6, or no case at all.
func TestWindowsWrapperRefusesRowsOutsideTheRelay(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "windows-fixture.sh"))
	if err != nil {
		t.Fatal(err)
	}
	for row, want := range map[string]string{
		"TestCephOSDIOIntegration suite osd=1 osd_store=bluestore osd_native_clients=1 partial=1": "does not use the host runtime",
		"TestCephIdleSessionsIntegration suite ip_family=6 runtime=host idle_sessions=1":          "is not IPv4",
		"TestCephNoSuchIntegration": "no case TestCephNoSuchIntegration",
	} {
		t.Run(row, func(t *testing.T) {
			env, err := wrapperEnvironment(t, string(script), row)
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("the wrapper's block for %s = %v, %v; want a refusal %q", row, env, err, want)
			}
		})
	}
}

// A serve that exits before it acquires any fixture resource records its
// cause in provider.error and says so with provider.unstarted; it never
// writes provider.stopped, the confirmation of a cleanup of acquired
// resources (integration/windows-fixture.sh, tools/windows_interop.py).
func TestServeRecordsAnExitBeforeAcquiringResources(t *testing.T) {
	project, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		env  map[string]string
		args []string
		want string
	}{
		"input admission": {env: map[string]string{"CEPH_MSGR_TEST_UNREAD_BY_ANY_INPUT": "1"},
			want: "no fixture input reads CEPH_MSGR_TEST_UNREAD_BY_ANY_INPUT"},
		"serve on another runtime": {env: map[string]string{"CEPH_MSGR_TEST_RUNTIME": "container"},
			want: "serve requires CEPH_MSGR_TEST_RUNTIME=host"},
		"missing product checkout": {args: []string{"-project", t.TempDir()}, want: "product checkout"},
	} {
		t.Run(name, func(t *testing.T) {
			for _, entry := range os.Environ() {
				if variable, _, _ := strings.Cut(entry, "="); strings.HasPrefix(variable, "CEPH_MSGR_") {
					t.Setenv(variable, "")
					_ = os.Unsetenv(variable)
				}
			}
			for variable, value := range tc.env {
				t.Setenv(variable, value)
			}
			out := t.TempDir()
			args := append([]string{"serve", "-project", project, "-output", out}, tc.args...)
			err := command(context.Background(), args)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("command(%v) = %v, want %q", args, err, tc.want)
			}
			recorded, readErr := os.ReadFile(filepath.Join(out, "provider.error"))
			if readErr != nil || !strings.Contains(string(recorded), tc.want) {
				t.Fatalf("provider.error = %q, %v; want the cause %q", recorded, readErr, tc.want)
			}
			if _, statErr := os.Stat(filepath.Join(out, "provider.unstarted")); statErr != nil {
				t.Fatalf("no provider.unstarted beside the cause: %v", statErr)
			}
			for _, marker := range []string{"provider.stopped", "provider.ready", "provider.cleanup.error"} {
				if _, statErr := os.Stat(filepath.Join(out, marker)); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("an exit before acquisition wrote %s (%v)", marker, statErr)
				}
			}
		})
	}
}
