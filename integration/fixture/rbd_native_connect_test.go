package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// rbdConnectBoundCheck parses one embedded worker and prints one line per
// rados.Rados handle: the client_mount_timeout its conf resolves to, or
// "missing". Any connect() argument is reported as "connect-args": the
// pinned binding ignores Rados.connect(timeout=...) (Ceph v20.2.4
// src/pybind/rados/rados.pyx), so only client_mount_timeout bounds
// rados_connect (src/librados/RadosClient.cc).
const rbdConnectBoundCheck = `
import ast, sys
tree = ast.parse(sys.stdin.read())
dicts = {}
for node in ast.walk(tree):
    if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name) and isinstance(node.value, ast.Dict):
        dicts[node.targets[0].id] = node.value
def entries(node):
    if isinstance(node, ast.Dict):
        return {k.value: v for k, v in zip(node.keys, node.values) if isinstance(k, ast.Constant)}
    if isinstance(node, ast.Name) and node.id in dicts:
        return entries(dicts[node.id])
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'dict' and len(node.args) == 1:
        found = entries(node.args[0])
        found.update({k.arg: k.value for k in node.keywords if k.arg})
        return found
    return {}
for node in ast.walk(tree):
    if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
        continue
    if node.func.attr == 'connect' and (node.args or node.keywords):
        print('connect-args')
    if node.func.attr == 'Rados' and isinstance(node.func.value, ast.Name) and node.func.value.id == 'rados':
        conf = next((k.value for k in node.keywords if k.arg == 'conf'), None)
        value = entries(conf).get('client_mount_timeout') if conf is not None else None
        print(value.value if isinstance(value, ast.Constant) else 'missing')
`

// rbdConnectBoundLines runs rbdConnectBoundCheck over one worker and returns
// its report lines (outputLines: a Windows python3 ends each with CRLF).
func rbdConnectBoundLines(t *testing.T, python, name, script string) []string {
	t.Helper()
	cmd := exec.Command(python, "-I", "-c", rbdConnectBoundCheck)
	cmd.Stdin = strings.NewReader(script)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatal("RBD worker connect check failed", name, err, string(output))
	}
	return outputLines(output)
}

// rbdConnectBound reports whether a worker's report names exactly handles
// librados handles, each bound by client_mount_timeout=30, and no connect()
// argument.
func rbdConnectBound(lines []string, handles int) bool {
	return slices.Equal(lines, slices.Repeat([]string{"30"}, handles))
}

// Every librados handle an embedded RBD worker opens must bound its connect
// through client_mount_timeout (30 s, the bound these workers stated), and
// none may pass the ignored Rados.connect timeout.
func TestRBDNativeWorkersBoundConnect(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	for name, worker := range map[string]struct {
		script  string
		handles int
	}{
		"base":              {rbdBaseNativePython, 1},
		"clone":             {rbdCloneNativePython, 2},
		"group":             {rbdGroupNativePython, 1},
		"journal":           {rbdJournalNativePython, 1},
		"lock":              {rbdLockNativePython, 1},
		"migration":         {rbdMigrationNativePython, 1},
		"migration-sources": {rbdMigrationSourcesNativePython, 1},
		"write":             {rbdWriteNativePython, 1},
	} {
		lines := rbdConnectBoundLines(t, python, name, nativeKeyPrelude+worker.script)
		if !rbdConnectBound(lines, worker.handles) {
			t.Errorf("RBD %s worker handles are not bound by client_mount_timeout=30: %q", name, lines)
		}
	}
}

// The connect bound check still rejects an unbound, wrongly bound, missing or
// connect-argument handle, whichever line terminator the checker emits.
func TestRBDConnectBoundRejectsUnboundHandles(t *testing.T) {
	for _, output := range []string{"30\n30\n", "30\r\n30\r\n", "30\r\n30"} {
		if lines := outputLines([]byte(output)); !rbdConnectBound(lines, 2) || rbdConnectBound(lines, 1) || rbdConnectBound(lines, 3) {
			t.Errorf("report %q parsed as %q", output, lines)
		}
	}
	for _, output := range []string{"", "30\r\n\r\n", "300\r\n", "3\r0\r\n", "missing\r\n", "30\r\nconnect-args\r\n", " 30\n"} {
		if rbdConnectBound(outputLines([]byte(output)), 1) {
			t.Errorf("report %q accepted as one bound handle", output)
		}
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	for name, worker := range map[string]struct {
		script string
		want   []string
	}{
		"bound":        {"import rados\nc = rados.Rados(conf={'client_mount_timeout': '30'})\nc.connect()\n", []string{"30"}},
		"no-conf":      {"import rados\nc = rados.Rados()\nc.connect()\n", []string{"missing"}},
		"no-timeout":   {"import rados\nc = rados.Rados(conf={'keyring': 'k'})\nc.connect()\n", []string{"missing"}},
		"wrong":        {"import rados\nc = rados.Rados(conf={'client_mount_timeout': '10'})\nc.connect()\n", []string{"10"}},
		"connect-args": {"import rados\nc = rados.Rados(conf={'client_mount_timeout': '30'})\nc.connect(timeout=30)\n", []string{"30", "connect-args"}},
	} {
		lines := rbdConnectBoundLines(t, python, name, worker.script)
		if !slices.Equal(lines, worker.want) {
			t.Errorf("%s: report %q, want %q", name, lines, worker.want)
		}
		if bound := rbdConnectBound(lines, 1); bound != (name == "bound") {
			t.Errorf("%s: bound=%v", name, bound)
		}
	}
}
