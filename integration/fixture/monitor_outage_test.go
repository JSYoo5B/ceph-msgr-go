package main

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Only a complete, successful quorum read counts as a MON answer; a command
// that may still run or whose output was cut is a fixture error.
func TestMonitorOutageReadClassification(t *testing.T) {
	for _, c := range []struct {
		name     string
		result   ceph.NativeCommandResult
		err      error
		answered bool
		fails    bool
	}{
		{name: "answered", result: ceph.NativeCommandResult{Stdout: []byte(`{"quorum":[0]}`)}, answered: true},
		{name: "connect timeout", result: ceph.NativeCommandResult{ExitCode: 1}},
		{name: "exit zero without JSON", result: ceph.NativeCommandResult{Stdout: []byte("partial")}},
		{name: "supervisor timeout", result: ceph.NativeCommandResult{TimedOut: true}, err: context.DeadlineExceeded},
		{name: "unstopped", err: errors.Join(context.DeadlineExceeded, &ceph.NativeCommandUnstoppedError{}), fails: true},
		{name: "truncated", result: ceph.NativeCommandResult{StderrTruncated: true, ExitCode: 1}, fails: true},
		{name: "control container error", err: errors.New("no control container"), fails: true},
	} {
		got, err := monitorOutageResult(c.result, c.err)
		if (err != nil) != c.fails || err == nil && got.Answered != c.answered {
			t.Fatal("MON outage read classification", c.name, got, err)
		}
	}
}

// The outage receipt is declared beside its control, so saveMetadata keeps
// it; so are the per-phase election receipts.
func TestMonitorQuorumReceiptsAreCollected(t *testing.T) {
	for _, name := range []string{"monitor-outage.json", "monitor-election-settled-baseline.json", "monitor-election-settled-degraded.json", "monitor-election-settled-restarted.json", "monitor-election-settled-resumed.json"} {
		if !diagnosticFiles[name] {
			t.Fatal("MON quorum receipt is not collected", name)
		}
	}
}
