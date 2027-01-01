package main

import (
	"errors"
	"strings"
	"testing"
)

// mgrAuthSampleLog holds the three pinned refusal lines of
// cephx_verify_authorizer between other lines, across two processes.
const mgrAuthSampleLog = `2026-12-01T00:00:00.000+0000 7f0 0 ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964) tentacle (stable), process ceph-mgr, pid 7
2026-12-01T00:00:01.000+0000 7f1 0 cephx: verify_authorizer could not get general service secret for service mgr secret_id=18446744073709551615
2026-12-01T00:00:01.100+0000 7f1 10 cephx: verify_authorizer: decoded service mgr secret_id=18446744073709551615
2026-12-01T00:00:02.000+0000 7f1 0 cephx: verify_authorizer could not get service secret for service mgr secret_id=12
debug 2026-12-01T00:00:03.000+0000 7f0 0 ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964) tentacle (stable), process ceph-mgr, pid 8
debug 2026-12-01T00:00:04.000+0000 7f1 0 cephx: cephx_verify_authorizer: could not decrypt ticket info: error decoding block for decryption
`

func TestScanAuthRefusalsRejectsUnknownFormat(t *testing.T) {
	for _, stamp := range []string{"", "2026-12-01T00:00:05.000+0000 7f1 0 "} {
		log := mgrAuthSampleLog + stamp + "cephx: verify_authorizer could not get general service secret for service mgr secret_id=12 trailing"
		_, _, err := scanAuthRefusals(strings.NewReader(log), 1<<20, 16)
		if err == nil || !strings.Contains(err.Error(), "line 7") || strings.Contains(err.Error(), "secret_id") {
			t.Fatal("expected only a line number for unknown refusal", err)
		}
	}
}

func TestScanAuthRefusalsKeepsKindsIDsAndProcesses(t *testing.T) {
	processes, events, err := scanAuthRefusals(strings.NewReader(mgrAuthSampleLog), 1<<20, 16)
	if err != nil || len(processes) != 2 || processes[1].PID != "8" {
		t.Fatal("processes", processes, err)
	}
	want := []mgrAuthEvent{
		{Line: 2, Time: "2026-12-01T00:00:01.000+0000", Process: 1, Kind: "general_secret_missing", Service: "mgr", SecretID: "18446744073709551615"},
		{Line: 4, Time: "2026-12-01T00:00:02.000+0000", Process: 1, Kind: "service_secret_missing", Service: "mgr", SecretID: "12"},
		{Line: 6, Time: "2026-12-01T00:00:04.000+0000", Process: 2, Kind: "ticket_undecryptable"},
	}
	if len(events) != len(want) {
		t.Fatal("events", events)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatal("event", i, events[i], want[i])
		}
	}
	if _, _, err := scanAuthRefusals(strings.NewReader(mgrAuthSampleLog), 100, 16); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatal("oversized log", err)
	}
	if _, _, err := scanAuthRefusals(strings.NewReader(mgrAuthSampleLog), 1<<20, 2); !errors.Is(err, errAuthEventsExceedBound) {
		t.Fatal("event bound", err)
	}
}
