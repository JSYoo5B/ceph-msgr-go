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

// TestMonRolePeerInputAddressFamilies runs the worker's own input check:
// the test formats its Go listener as v2:<netip.AddrPort>/<nonce>, which is
// bracketed for IPv6, and both families must pass while every other shape
// stays malformed.
func TestMonRolePeerInputAddressFamilies(t *testing.T) {
	cases := map[string]bool{
		"v2:172.18.0.5:40123/1234567":           true,
		"v2:[fd00:1:2::5]:40123/1234567":        true,
		"v2:[::1]:3300/0":                       true,
		"v2:[2001:db8:0:0:1:0:0:1]:3300/7":      true,
		"v2:172.18.0.5:40123/4294967295":        true,
		"v2:172.18.0.5:40123/4294967296":        false, // nonce wider than 32 bits
		"v2:fd00:1:2::5:40123/1234567":          false, // IPv6 without brackets
		"v2:[172.18.0.5]:40123/1234567":         false, // IPv4 in brackets
		"v2:[::ffff:172.18.0.5]:40123/1234567":  false, // mapped dotted tail
		"v2:[fe80::1%eth0]:40123/1234567":       false, // zone
		"v2:[fd00::g]:40123/1234567":            false,
		"v2:[FD00::5]:40123/1234567":            false, // netip prints lowercase
		"v2:[fd00::5]:0/1234567":                false,
		"v2:[fd00::5]:65536/1234567":            false,
		"v2:[fd00::5]:40123":                    false, // no nonce
		"v1:[fd00::5]:40123/1234567":            false,
		"v2:300.18.0.5:40123/1234567":           false,
		"v2:172.18.0.5:40123/1234567 -m x":      false,
		"[v2:[fd00::5]:40123/1234567]":          false, // the worker adds the vector brackets itself
		"v2:[fd00::5]:40123/1234567\n":          false,
		"v2:[1:2:3:4:5:6:7:8:9]:40123/1234567":  false,
		"v2:[fd00::5]]:40123/1234567":           false,
		"v2:[[fd00::5]:40123/1234567":           false,
		"v2:172.18.0.5:40123/12345678901":       false,
		"v2:[fd00:0000:0000:0000::5]:3300/1234": true, // still one IPv6 address
	}
	inputs := make([]map[string]any, 0, len(cases)+3)
	want := make([]bool, 0, len(cases)+3)
	for address, ok := range cases {
		inputs = append(inputs, map[string]any{"address": address, "id": "peer1", "key": "AQBzAAAAAAAAABAA0123456789abcdefABCDEF==", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"})
		want = append(want, ok)
	}
	// The other fields keep their checks.
	for _, bad := range []map[string]any{
		{"address": "v2:[fd00::5]:3300/1", "id": "Peer", "key": "AQBzAAAAAAAAABAA0123456789abcdefABCDEF==", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"},
		{"address": "v2:[fd00::5]:3300/1", "id": "peer1", "key": "short", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"},
		{"address": []string{"v2:[fd00::5]:3300/1"}, "id": "peer1", "key": "AQBzAAAAAAAAABAA0123456789abcdefABCDEF==", "fsid": "11493119-1be6-493d-bef4-a35a32564bb6"},
	} {
		inputs = append(inputs, bad)
		want = append(want, false)
	}
	encoded, err := json.Marshal(inputs)
	if err != nil {
		t.Fatal(err)
	}
	output, err := exec.CommandContext(t.Context(), fixturePython(t), "-I", "-c", monRolePeerInput+`
import json, sys
print(json.dumps([valid_request(r) for r in json.loads(sys.argv[1])]))
`, string(encoded)).CombinedOutput()
	if err != nil {
		t.Fatalf("worker input check: %v: %s", err, output)
	}
	var got []bool
	if err := json.Unmarshal(output, &got); err != nil || len(got) != len(want) {
		t.Fatalf("worker input check output %s: %v", output, err)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("input %v: valid=%t, want %t", inputs[i], got[i], want[i])
		}
	}
}

// TestMonRoleClientDiagnostics runs the worker and its Python child without
// Ceph. A successful df must not replace evidence from an earlier failure.
func TestMonRoleClientDiagnostics(t *testing.T) {
	const harness = `
import json, pathlib, subprocess, sys
pathlib.Path('input.json').write_text(json.dumps({
    'address':'v2:192.0.2.1:3300/1', 'id':'peer1', 'key':'A'*32,
    'fsid':'11493119-1be6-493d-bef4-a35a32564bb6'}))
real_run = subprocess.run
def invoke(argv, **kwargs):
    if argv[0] == 'python3':
        return real_run(argv, **kwargs)
    assert argv[0] in ('ceph', 'rados')
    with open(argv[argv.index('--log-file') + 1], 'a') as f:
        print('2026-01-01 private', 'mon_command(health)' if argv[0] == 'ceph' else 'statfs(2)', file=f)
    return subprocess.CompletedProcess(argv, 0, b'{"pools":[], "total_objects":317}')
subprocess.run = invoke
`
	const binding = `
import faulthandler, os, sys
class Rados:
    def __init__(self, **kwargs):
        assert faulthandler.is_enabled()
        print('private ' + kwargs['conf']['keyring'], flush=True)
    def __enter__(self):
        return self
    def __exit__(self, *args):
        pass
    def ping_monitor(self, ident):
        if os.getenv('STOP_AT_PING') == '1':
            print('Fatal Python error: Segmentation fault', flush=True)
            faulthandler.dump_traceback(file=sys.stdout)
            os._exit(17)
        return 'fixture-pong'
    def mon_command(self, *args, **kwargs):
        return 0, b'fixture-version', ''
    def create_pool(self, pool):
        pass
`
	for _, stop := range []string{"0", "1"} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "rados.py"), []byte(binding), 0600); err != nil {
			t.Fatal(err)
		}
		worker := strings.Replace(monRolePeerWorker, "/out/mon-role-peer-input.json", "input.json", 1)
		cmd := exec.CommandContext(t.Context(), fixturePython(t), "-I", "-c", harness+worker, "client", "10")
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "STOP_AT_PING="+stop, "PYTHONPATH="+dir)
		raw, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("worker: %v: %s", err, raw)
		}
		var receipt struct {
			Steps []struct {
				Exit int
				Tail []string `json:"log_tail"`
			}
			Tail []string `json:"log_tail"`
		}
		if err := json.Unmarshal(raw, &receipt); err != nil || len(receipt.Steps) != 3 ||
			!slices.Equal(receipt.Steps[0].Tail, []string{"mon_command"}) || !slices.Equal(receipt.Steps[2].Tail, []string{"statfs"}) || len(receipt.Tail) != 0 {
			t.Fatalf("client logs: %v: %s", err, raw)
		}
		python := receipt.Steps[1]
		want := []string{"librados import", "librados init", "librados connect", "librados ping_monitor"}
		if stop == "1" {
			if python.Exit != 17 || len(python.Tail) != 6 || !slices.Equal(python.Tail[:4], want) ||
				python.Tail[4] != "Fatal Python error: Segmentation fault" || !strings.HasPrefix(python.Tail[5], "  File \"<string>\", line ") {
				t.Fatalf("interrupted ping: %s", raw)
			}
		} else if python.Exit != 0 || !slices.Equal(python.Tail, append(want, "librados mon_command", "librados create_pool", "librados shutdown", "librados done")) {
			t.Fatalf("completed client: %s", raw)
		}
	}
}
