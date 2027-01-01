package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// monSetupStandIns makes the worker's subprocess.run start each MON setup
// tool as a Python child that records its name and, as ceph-mon, prints a
// diagnostic and fails. The worker's own arguments, redirections and error
// handling stay in effect. An executable script on PATH would need a shebang,
// which Windows does not interpret.
const monSetupStandIns = `
import subprocess, sys
native_run = subprocess.run
stand_in = '''
import sys
with open('steps', 'a') as f:
    f.write(sys.argv[1] + ' ')
if sys.argv[1] == 'ceph-mon':
    print('private-diagnostic', flush=True)
    print('private-diagnostic', file=sys.stderr)
    sys.exit(1)
'''
def run(args, **options):
    return native_run([sys.executable, '-c', stand_in] + args, **options)
subprocess.run = run
`

func TestMonPeerSetupDiagnostics(t *testing.T) {
	dir := t.TempDir()
	input, err := json.Marshal(map[string]string{
		"id": "first", "address": "v2:127.0.0.1:21100/0", "mode": "secure",
		"fsid": "fc17292f-49d2-47cc-abed-c318007c8014", "key": strings.Repeat("x", 40),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "mon-session-input.json"), input, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "daemon-releases.json"), []byte(`{"oracle":{"family":"tentacle"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	worker := strings.ReplaceAll(monPeerSessionWorker, "/out/", "./")
	cmd := exec.CommandContext(t.Context(), fixturePython(t), "-I", "-c", monSetupStandIns+worker)
	cmd.Dir = dir
	output, err := cmd.CombinedOutput()
	if strings.Contains(string(output), "private-diagnostic") {
		t.Fatal("the worker exposed the private diagnostic of a setup step")
	}
	steps, readErr := os.ReadFile(filepath.Join(dir, "steps"))
	if !slices.Equal(strings.Fields(string(steps)), []string{"monmaptool", "ceph-mon"}) {
		t.Fatalf("setup ran %q (%v), want monmaptool and then ceph-mon; worker: %v", steps, readErr, err)
	}
	if err == nil || strings.TrimSpace(string(output)) != "ceph-mon setup exit=1" {
		t.Fatal("expected only the failing MON setup step and exit status", err)
	}
}
