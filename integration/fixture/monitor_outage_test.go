package main

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Only a complete, successful quorum read and the CLI's own connect timeout
// are observations; a MON or authentication refusal, a local CLI failure, a
// command that may still run or ran past its supervisor deadline, and cut
// output are fixture errors.
func TestMonitorOutageReadClassification(t *testing.T) {
	for _, c := range []struct {
		name    string
		result  ceph.NativeCommandResult
		err     error
		outcome string
	}{
		{name: "answered", result: ceph.NativeCommandResult{Stdout: []byte(`{"quorum":[0]}`)}, outcome: "answered"},
		{name: "connect thread timeout", result: ceph.NativeCommandResult{ExitCode: 1, Stderr: []byte("timed out\n")}, outcome: "connect-timeout"},
		{name: "librados connect timeout", result: ceph.NativeCommandResult{ExitCode: 1, Stderr: []byte("2026-12-05T00:00:00.000+0000 7f00 -1 monclient: hunting\n[errno 110] RADOS timed out (error connecting to the cluster)\n")}, outcome: "connect-timeout"},
		{name: "authentication refusal", result: ceph.NativeCommandResult{ExitCode: 13, Stderr: []byte("[errno 13] RADOS permission denied (error connecting to the cluster)\n")}},
		{name: "MON command error", result: ceph.NativeCommandResult{ExitCode: 22, Stderr: []byte("Error EINVAL: invalid command\n")}},
		{name: "local configuration error", result: ceph.NativeCommandResult{ExitCode: 1, Stderr: []byte("Error initializing cluster client: ObjectNotFound('RADOS object not found (error calling conf_read_file)')\n")}},
		{name: "exit one without stderr", result: ceph.NativeCommandResult{ExitCode: 1}},
		{name: "timeout text with another exit code", result: ceph.NativeCommandResult{ExitCode: 2, Stderr: []byte("timed out\n")}},
		{name: "exit zero without JSON", result: ceph.NativeCommandResult{Stdout: []byte("partial")}},
		{name: "supervisor timeout", result: ceph.NativeCommandResult{TimedOut: true}, err: context.DeadlineExceeded},
		{name: "unstopped", err: errors.Join(context.DeadlineExceeded, &ceph.NativeCommandUnstoppedError{})},
		{name: "truncated", result: ceph.NativeCommandResult{StderrTruncated: true, ExitCode: 1, Stderr: []byte("timed out")}},
		{name: "control container error", err: errors.New("no control container")},
	} {
		got, err := monitorOutageResult(c.result, c.err)
		if (err == nil) != (c.outcome != "") || got.Outcome != c.outcome {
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
