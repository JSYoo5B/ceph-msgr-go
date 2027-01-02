package main

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// These diagnostics are observations, never evidence that a failed mutation
// completed. They do not change its journal outcome or permit a replay.
type rbdClonePhase struct {
	Status    string `json:"status"`
	Token     string `json:"token,omitempty"`
	Action    string `json:"action,omitempty"`
	RequestID int64  `json:"request_id,omitempty"`
	Phase     string `json:"phase,omitempty"`
}

func rbdCloneDiagnosticScope(token, action string) bool {
	_, err := hex.DecodeString(token)
	return len(token) == 32 && token == strings.ToLower(token) && err == nil && slices.Contains(rbdCloneActions, action)
}

func readRBDClonePhase(out, token, action string, id int64) rbdClonePhase {
	invalid := rbdClonePhase{Status: "invalid"}
	if !rbdCloneDiagnosticScope(token, action) || id <= 0 {
		return invalid
	}
	path := filepath.Join(out, "rbd-clone-"+action+"-phase.json")
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return rbdClonePhase{Status: "missing"}
	}
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return invalid
	}
	f, err := os.Open(path)
	if err != nil {
		return invalid
	}
	defer func() { _ = f.Close() }()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return invalid
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	var phase rbdClonePhase
	if err != nil || len(data) > 4096 || json.Unmarshal(data, &phase) != nil || phase.Token != token || phase.Action != action || phase.RequestID != id ||
		!slices.Contains([]string{"client-create", "client-connect", "traced-client-create", "traced-client-connect", "traced-ioctx-open", "traced-ioctx-close", "traced-client-shutdown", "trace-extract", "flatten-image-open", "flatten-call", "flatten-returned", "flatten-image-closed", "observe", "ioctx-close", "client-shutdown", "complete"}, phase.Phase) {
		return invalid
	}
	phase.Status = "captured"
	return phase
}

type rbdClonePartialTrace struct {
	Status      string               `json:"status"`
	Truncated   bool                 `json:"truncated"`
	Trace       []rbdCloneTrace      `json:"trace"`
	CopyupTrace []rbdCloneCopyupLine `json:"copyup_trace"`
}

// The independent process imports no Ceph bindings and reads only this scope's
// fixed trace file. It exports the same data-object projection as the driver,
// with bounded input, line width and record count. A partial final line is not
// an observation. Raw trace contents and filesystem errors stay private.
//
//go:embed drivers/rbd_clone_diagnostics.py
var rbdClonePartialTracePython string

func (c *fixtureCluster) captureRBDCloneTrace(ctx context.Context, token, action string) rbdClonePartialTrace {
	failed := rbdClonePartialTrace{Status: "capture-error"}
	if !rbdCloneDiagnosticScope(token, action) || !rbdCloneTraced(action) {
		return rbdClonePartialTrace{Status: "invalid"}
	}
	process, err := c.cluster.RunNativeCommand(ctx, c.Container, ceph.NativeCommand{
		Argv:    []string{"python3", "-c", rbdClonePartialTracePython + "\nprint(json.dumps(collect('/tmp', sys.argv[1], sys.argv[2])))\n", token, action},
		Timeout: 8 * time.Second, MaxStdout: 96 << 10, MaxStderr: 4096, Label: "owned RBD clone partial trace",
	})
	var result rbdClonePartialTrace
	if err != nil || !process.Complete() || process.ExitCode != 0 || json.Unmarshal(process.Stdout, &result) != nil ||
		!slices.Contains([]string{"captured", "missing", "invalid", "read-error"}, result.Status) ||
		len(result.Trace) != 0 && !rbdCloneTraceValid(result.Trace) || !rbdCloneCopyupTraceValid(result.CopyupTrace) {
		return failed
	}
	return result
}
