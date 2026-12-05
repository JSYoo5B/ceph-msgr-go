package testcluster

import (
	"encoding/json"
	"testing"
	"time"
)

func monitorQuorumExpected() MonitorElectionExpectation {
	return MonitorElectionExpectation{FSID: "f", Epoch: 3,
		Members: []MonitorElectionMember{{"a", 0}, {"b", 1}, {"c", 2}},
		Quorum:  []string{"b", "c"}, Label: "degraded"}
}

func monitorQuorumReceipt() MonitorElectionReceipt {
	expected := monitorQuorumExpected()
	at := time.Unix(1700000000, 0).UTC()
	observed := MonitorElectionObservation{ObservedAt: at, FSID: "f", MapEpoch: 3, ElectionEpoch: 13, Members: expected.Members, Quorum: []string{"b", "c"}, Leader: "b"}
	second := observed
	second.ObservedAt = at.Add(2 * time.Second)
	return MonitorElectionReceipt{SchemaVersion: 1, RequestID: "7", Expected: expected, First: observed, Second: second}
}

func TestCheckMonitorElectionReceiptAcceptsOnlyItsOwnStableRequest(t *testing.T) {
	encode := func(r MonitorElectionReceipt) []byte {
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	if got, err := CheckMonitorElectionReceipt(encode(monitorQuorumReceipt()), "7", monitorQuorumExpected()); err != nil || got.Second.Leader != "b" {
		t.Fatal("stable degraded receipt refused", got, err)
	}
	for name, change := range map[string]func(*MonitorElectionReceipt){
		"other request":         func(r *MonitorElectionReceipt) { r.RequestID = "8" },
		"other expectation":     func(r *MonitorElectionReceipt) { r.Expected.Label = "baseline" },
		"other quorum":          func(r *MonitorElectionReceipt) { r.Second.Quorum = []string{"a", "b"} },
		"leader outside quorum": func(r *MonitorElectionReceipt) { r.First.Leader, r.Second.Leader = "a", "a" },
		"no leader":             func(r *MonitorElectionReceipt) { r.First.Leader, r.Second.Leader = "", "" },
		"leader changed":        func(r *MonitorElectionReceipt) { r.Second.Leader = "c" },
		"election changed":      func(r *MonitorElectionReceipt) { r.Second.ElectionEpoch = 15 },
		"other map epoch":       func(r *MonitorElectionReceipt) { r.First.MapEpoch = 4 },
		"reads too close":       func(r *MonitorElectionReceipt) { r.Second.ObservedAt = r.First.ObservedAt.Add(time.Second) },
		"schema":                func(r *MonitorElectionReceipt) { r.SchemaVersion = 2 },
	} {
		receipt := monitorQuorumReceipt()
		change(&receipt)
		if _, err := CheckMonitorElectionReceipt(encode(receipt), "7", monitorQuorumExpected()); err == nil {
			t.Error("receipt accepted", name)
		}
	}
}

func TestCheckMonitorOutageRequiresNoAnswerFromTheNamedMonitors(t *testing.T) {
	receipt := func(outcome string, code int, stderr string, monitors ...string) []byte {
		data, err := json.Marshal(MonitorOutage{SchemaVersion: 1, RequestID: "9", ObservedAt: time.Unix(1700000000, 0), Monitors: monitors, Outcome: outcome, ExitCode: code, Stderr: stderr})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	const timeout = "timed out"
	monitors := []string{"c", "a", "b"}
	for _, c := range []struct {
		name string
		data []byte
		id   string
		ok   bool
	}{
		{"connect timeout", receipt("connect-timeout", 1, timeout, "a", "b", "c"), "9", true},
		{"answered", receipt("answered", 0, "", "a", "b", "c"), "9", false},
		{"unclassified failure", receipt("", 1, "Error EACCES: access denied", "a", "b", "c"), "9", false},
		{"connect timeout with another exit code", receipt("connect-timeout", 13, timeout, "a", "b", "c"), "9", false},
		{"connect timeout without stderr", receipt("connect-timeout", 1, "", "a", "b", "c"), "9", false},
		{"other request", receipt("connect-timeout", 1, timeout, "a", "b", "c"), "8", false},
		{"other MONs", receipt("connect-timeout", 1, timeout, "a", "b"), "9", false},
	} {
		if _, err := CheckMonitorOutage(c.data, c.id, monitors); (err == nil) != c.ok {
			t.Error("outage receipt", c.name, err)
		}
	}
}
