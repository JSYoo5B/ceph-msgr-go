package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// monitorOutage is the native observation of a complete MON outage: one
// native CLI quorum read through the fixture's own client configuration,
// which names every owned MON, while a test holds all of them stopped. The
// read is bounded by a three-second connect timeout. Answered is true only
// when a MON returned a complete quorum read; the test judges the receipt.
type monitorOutage struct {
	SchemaVersion int       `json:"schema_version"`
	RequestID     string    `json:"request_id"`
	ObservedAt    time.Time `json:"observed_at"`
	Monitors      []string  `json:"monitors"`
	Answered      bool      `json:"answered"`
	ExitCode      int       `json:"exit_code"`
	TimedOut      bool      `json:"timed_out"`
}

// monitorOutageResult classifies the native read. A command that may still
// run, or whose output was cut, is a fixture error rather than an outage.
func monitorOutageResult(result ceph.NativeCommandResult, err error) (monitorOutage, error) {
	var unstopped *ceph.NativeCommandUnstoppedError
	if errors.As(err, &unstopped) {
		return monitorOutage{}, err
	}
	if result.StdoutTruncated || result.StderrTruncated {
		return monitorOutage{}, errors.New("native MON outage read output was truncated")
	}
	if result.TimedOut || errors.Is(err, context.DeadlineExceeded) {
		return monitorOutage{TimedOut: true, ExitCode: result.ExitCode}, nil
	}
	if err != nil {
		return monitorOutage{}, err
	}
	return monitorOutage{Answered: result.ExitCode == 0 && json.Valid(result.Stdout), ExitCode: result.ExitCode}, nil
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
