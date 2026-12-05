package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// monitorOutage is the native observation of a complete MON outage: one
// native CLI quorum read through the fixture's own client configuration,
// which names every owned MON, while a test holds all of them stopped. The
// read is bounded by a three-second connect timeout. Outcome is "answered"
// when a MON returned a complete quorum read, or "connect-timeout" when the
// CLI reported that it could not connect to any MON in time; Stderr keeps
// the CLI's final stderr line that the classification matched. The test
// judges the receipt.
type monitorOutage struct {
	SchemaVersion int       `json:"schema_version"`
	RequestID     string    `json:"request_id"`
	ObservedAt    time.Time `json:"observed_at"`
	Monitors      []string  `json:"monitors"`
	Outcome       string    `json:"outcome"`
	ExitCode      int       `json:"exit_code"`
	Stderr        string    `json:"stderr"`
}

// cliConnectTimeouts are the final stderr lines with which the v20.2.4 ceph
// CLI (src/ceph.in) exits 1 when it cannot connect within --connect-timeout:
// its own connect-thread deadline (src/pybind/ceph_argparse.py
// run_in_thread), or librados reporting ETIMEDOUT from rados_connect
// (src/pybind/rados/rados.pyx TimedOut).
var cliConnectTimeouts = []string{
	"timed out",
	"[errno 110] RADOS timed out (error connecting to the cluster)",
}

// lastStderrLine returns the final non-empty stderr line, bounded so that a
// receipt or an error stays small.
func lastStderrLine(stderr []byte) string {
	lines := strings.Split(strings.TrimSpace(string(stderr)), "\n")
	line := strings.TrimSpace(lines[len(lines)-1])
	if len(line) > 256 {
		line = line[:256]
	}
	return line
}

// monitorOutageResult classifies the native read. Only a complete quorum
// read and the CLI's own connect timeout are observations; any other result
// (a command that may still run or ran past its supervisor deadline, cut
// output, a MON or authentication refusal, a local CLI failure) is a fixture
// error that carries the CLI's final stderr line.
func monitorOutageResult(result ceph.NativeCommandResult, err error) (monitorOutage, error) {
	var unstopped *ceph.NativeCommandUnstoppedError
	if errors.As(err, &unstopped) {
		return monitorOutage{}, err
	}
	if result.StdoutTruncated || result.StderrTruncated {
		return monitorOutage{}, errors.New("native MON outage read output was truncated")
	}
	if result.TimedOut || errors.Is(err, context.DeadlineExceeded) {
		return monitorOutage{}, errors.New("native MON outage read ran past its supervisor deadline instead of the CLI connect timeout")
	}
	if err != nil {
		return monitorOutage{}, err
	}
	line := lastStderrLine(result.Stderr)
	switch {
	case result.ExitCode == 0 && json.Valid(result.Stdout):
		return monitorOutage{Outcome: "answered", ExitCode: 0, Stderr: line}, nil
	case result.ExitCode == 1 && slices.Contains(cliConnectTimeouts, line):
		return monitorOutage{Outcome: "connect-timeout", ExitCode: 1, Stderr: line}, nil
	}
	return monitorOutage{}, fmt.Errorf("native MON outage read is neither a quorum read nor a connect timeout: exit %d, stderr %q", result.ExitCode, line)
}

func (c *fixtureCluster) controlMonitorOutageRequest(ctx context.Context, out string, fields []string) error {
	if len(fields) != 1 {
		return errors.New("invalid MON outage observation request")
	}
	monitors, err := c.cluster.Monitors(ctx)
	if err != nil {
		return err
	}
	var names []string
	for _, daemon := range monitors {
		names = append(names, daemon.DaemonName)
	}
	slices.Sort(names)
	call, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	control, err := c.cluster.ControlContainer(call)
	if err != nil {
		return err
	}
	result, runErr := c.cluster.RunNativeCommand(call, control, ceph.NativeCommand{
		Argv:    []string{"ceph", "--connect-timeout", "3", "quorum_status", "--format", "json"},
		Timeout: 15 * time.Second, MaxStdout: 1 << 20, MaxStderr: 16 << 10, Label: "native MON outage read",
	})
	receipt, err := monitorOutageResult(result, runErr)
	if err != nil {
		return err
	}
	receipt.SchemaVersion, receipt.RequestID, receipt.ObservedAt, receipt.Monitors = 1, fields[0], time.Now().UTC(), names
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	return publishAckData(out, "monitor-outage.json", data)
}

var _ = defineRequestControl("verify-monitor-outage", controlAfterRanked, (*fixtureCluster).controlMonitorOutageRequest)

// saveMetadata (diagnostics.go) collects the last outage observation.
var _ = collectDiagnosticFiles("monitor-outage.json")
