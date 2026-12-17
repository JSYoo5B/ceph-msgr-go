package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// rgwNativeEnv routes a catalog row to the dedicated RGW checkpoints of this
// module (TestRGWNative*Integration) instead of the controller's own fixture.
// The native workflow forwards it from the row parameter rgw_native.
const rgwNativeEnv = "CEPH_MSGR_TEST_RGW_NATIVE"

// rgwNativeStream is the file, in the run's diagnostics directory, that keeps
// the selected checkpoint's raw test2json stream for the trusted result gate
// (tools/native_test_results.py, tools/rgw_native_gate.py).
const rgwNativeStream = "rgw-native.jsonl"

// rgwNativeSuite is the suite name the controller prints before the
// checkpoint's output, as it prints api and client for the product suites.
const rgwNativeSuite = "fixture"

// rgwNativeCheckpoint is the name of a test a row may route to: a top-level
// TestRGWNative...Integration test of this module, which starts and removes
// its own owned RGW cluster; the controller starts none. The trusted planner
// admits a routed row only for a checkpoint declared with its row
// (//scenario:row ... rgw_native=1) and verified by its own module of
// tools/rgw_native_gate.py, so no list here names the checkpoints. A name of
// word characters only is no regular expression beyond itself, so ^Name$
// selects that one test.
var rgwNativeCheckpoint = regexp.MustCompile(`^TestRGWNative\w*Integration$`)

// rgwNativeTimeout bounds one checkpoint's go test process, as the
// development workflow (.github/workflows/rgw-native.yml) does.
const rgwNativeTimeout = "20m"

// rgwNativeTarget returns the routed test of an exact selector ^Name$.
func rgwNativeTarget(selector string) (string, bool) {
	name, anchored := strings.CutPrefix(selector, "^")
	name, ended := strings.CutSuffix(name, "$")
	if !anchored || !ended || !rgwNativeCheckpoint.MatchString(name) {
		return "", false
	}
	return name, true
}

// rgwNativeListed requires Go's own test listing of the module in dir to hold
// exactly name for the selector ^name$, so a checkpoint name this module does
// not declare is refused before anything runs.
func rgwNativeListed(ctx context.Context, dir, name string) error {
	cmd := exec.CommandContext(ctx, "go", "test", "-mod=readonly", "-list", "^"+name+"$", ".")
	cmd.Dir = dir
	cmd.Env = environment(map[string]string{"GOWORK": "off"}, true)
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("RGW native checkpoint %s: go test -list: %w", name, err)
	}
	var listed []string
	for _, line := range strings.Split(strings.TrimSpace(string(output)), "\n") {
		if line != "" && !strings.HasPrefix(line, "ok ") {
			listed = append(listed, line)
		}
	}
	if !slices.Equal(listed, []string{name}) {
		return fmt.Errorf("RGW native checkpoint %s: the fixture module lists %q for ^%s$", name, listed, name)
	}
	return nil
}

// rgwNativeProfileProblem admits a routed row only as the checkpoints run:
// one exact checkpoint name, no capability or sequence, and every other input at
// the value the checkpoint itself uses (its cluster is fixed by
// rgwNativeStartFixture: Tentacle 20.2.4 pinned image, secure Messenger v2,
// aes256k keys and service tickets, IPv4, one MON/BlueStore OSD, one or two MGRs and one
// gateway). An input the checkpoint would ignore is refused rather than shown
// in the job's name without effect.
func rgwNativeProfileProblem(p profile) error {
	if _, ok := rgwNativeTarget(p.testRun); !ok {
		return fmt.Errorf("%s=1 requires CEPH_MSGR_TEST_RUN to be exactly ^Name$ of one checkpoint %s, not %q", rgwNativeEnv, rgwNativeCheckpoint, p.testRun)
	}
	defaults := []struct{ name, value, want string }{
		{"CEPH_MSGR_TEST_IMAGE", p.image, profileDefaultImage},
		{"CEPH_MSGR_TEST_KEY_TYPE", p.keyType, "aes256k"},
		{"CEPH_MSGR_TEST_SERVICE_CIPHER", p.serviceCipher, "aes256k"},
		{"CEPH_MSGR_TEST_CONNECTION_MODE", p.connectionMode, "secure"},
		{"CEPH_MSGR_TEST_IP_FAMILY", p.ipFamily, "4"},
		{"CEPH_MSGR_TEST_RUNTIME", p.runtime, "container"},
		{"CEPH_MSGR_TEST_MGR_COUNT", p.mgrCount, "2"},
		{"CEPH_MSGR_TEST_OSD", flagValue(p.osd), "0"},
		{"CEPH_MSGR_TEST_OSD_PROFILE", p.osdProfile, "legacy-v6"},
		{"CEPH_MSGR_TEST_OSD_STORE", p.osdStore, "memstore"},
		{"CEPH_MSGR_TEST_OSD_REPLICAS", p.osdReplicas, "1"},
		{"CEPH_MSGR_TEST_OSD_CACHE_POOLS", flagValue(p.osdCachePools), "0"},
		{"CEPH_MSGR_TEST_MGR_SERVICE", flagValue(p.mgrService), "0"},
		{"CEPH_MSGR_TEST_MON_PING", flagValue(p.monPing), "0"},
		{"CEPH_MSGR_TEST_MDS_FRESH", flagValue(p.mdsFresh), "0"},
		{"CEPH_MSGR_TEST_RBD", flagValue(p.rbdBase), "0"},
		{"CEPH_MSGR_TEST_RACE", flagValue(p.race), "0"},
		{"CEPH_MSGR_TEST_EXPIRE_TICKETS", flagValue(p.expireTickets), "0"},
		{"CEPH_MSGR_TEST_IDLE_SESSIONS", flagValue(p.idleSessions), "0"},
		{"CEPH_MSGR_TEST_AUTH_EPOCH", flagValue(p.authEpoch), "0"},
		{"CEPH_MSGR_TEST_SHORT_TICKETS", flagValue(p.shortTickets), "0"},
		{"CEPH_MSGR_TEST_NATIVE_MGR_PREPARATION", flagValue(p.nativeMgrPreparation), "0"},
		{"CEPH_MSGR_TEST_MODE_REJECTION", p.modeRejection, ""},
		{"CEPH_MSGR_TEST_MAPPED_IPV6", flagValue(p.mappedIPv6), "0"},
		{"CEPH_MSGR_STRESS_DURATION", p.stressDuration, ""},
		{"CEPH_MSGR_TEST_OSD_SOAK", p.osdSoak, ""},
		{"CEPH_MSGR_TEST_MON_FREEZE", p.monFreeze.value(), ""},
		{"CEPH_MSGR_TEST_CAPABILITIES", p.capabilities, ""},
		{"CEPH_MSGR_TEST_SPARSE_READ_ORACLE", p.sparseReadOracle, ""},
		{"CEPH_MSGR_TEST_MAPEXT_ORACLE", p.mapExtOracle, ""},
		{"CEPH_MSGR_TEST_U64_XATTR_ORACLE", p.u64XattrOracle, ""},
		{"CEPH_MSGR_TEST_WRITESAME_ORACLE", p.writeSameOracle, ""},
	}
	for _, input := range defaults {
		if input.value != input.want {
			return fmt.Errorf("%s=1 runs a checkpoint with its own fixed cluster; %s must be %q, not %q", rgwNativeEnv, input.name, input.want, input.value)
		}
	}
	// The MDS variants are only valid on top of MDS_FRESH=1, refused above.
	return nil
}

// runRGWNative runs the routed checkpoint of p with go test in this module
// and starts no fixture of its own; a name the module does not list is
// refused first. The raw test2json stream goes to
// rgwNativeStream in the diagnostics directory, which must not exist yet, so
// a stream of an earlier run is never read as this run's result. The output
// of each event is printed after "Running Ceph test suite: fixture", as the
// product suites print their verbose results.
func runRGWNative(ctx context.Context, project string, p profile, stdout io.Writer) error {
	name, ok := rgwNativeTarget(p.testRun)
	if !ok || !p.rgwNative {
		return errors.New("RGW native routing requires an admitted RGW profile")
	}
	if p.diagnostics == "" {
		return errors.New("RGW native routing requires CEPH_MSGR_TEST_DIAGNOSTICS for its test2json stream")
	}
	if err := os.MkdirAll(p.diagnostics, 0o700); err != nil {
		return err
	}
	stream, err := os.OpenFile(filepath.Join(p.diagnostics, rgwNativeStream), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("RGW native stream: %w", err)
	}
	defer func() { _ = stream.Close() }()
	dir := filepath.Join(project, "integration", "fixture")
	if err := rgwNativeListed(ctx, dir, name); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "go", rgwNativeArguments(name)...)
	cmd.Dir = dir
	cmd.Env = environment(map[string]string{rgwNativeEnv: "1", "GOWORK": "off"}, true)
	cmd.Stderr = os.Stderr
	output, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(stdout, "Running Ceph test suite: %s\n", rgwNativeSuite); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("RGW native checkpoint %s: %w", name, err)
	}
	copyErr := copyTestStream(output, stream, stdout)
	waitErr := cmd.Wait()
	if waitErr != nil {
		waitErr = fmt.Errorf("RGW native checkpoint %s: %w", name, waitErr)
	}
	return errors.Join(waitErr, copyErr, stream.Sync())
}

// rgwNativeArguments is the go test command of one routed checkpoint.
func rgwNativeArguments(name string) []string {
	return []string{"test", "-mod=readonly", "-json", "-count=1", "-timeout=" + rgwNativeTimeout, "-run", "^" + name + "$", "."}
}

// copyTestStream keeps every line of a test2json stream and prints the output
// text of its events; a line that is not an event is printed as it is.
func copyTestStream(input io.Reader, stream, text io.Writer) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 0, 64*1024), 16<<20)
	for scanner.Scan() {
		line := scanner.Bytes()
		if _, err := stream.Write(append(slices.Clone(line), '\n')); err != nil {
			return err
		}
		var event struct{ Action, Output string }
		if err := json.Unmarshal(line, &event); err != nil {
			if _, err := fmt.Fprintf(text, "%s\n", line); err != nil {
				return err
			}
			continue
		}
		if event.Action == "output" {
			if _, err := io.WriteString(text, event.Output); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}
