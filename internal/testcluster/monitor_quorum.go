package testcluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"time"
)

// MonitorElectionMember is one member of the authenticated MON map, by its
// bare name and rank.
type MonitorElectionMember struct {
	Name string `json:"name"`
	Rank uint32 `json:"rank"`
}

// MonitorElectionExpectation is what a test asks the fixture's settled
// election barrier for (integration/fixture/monitor_election.go): the
// cluster, the MON map epoch and members, the quorum names and the phase.
// Label "baseline" is the full owned quorum before a fault, "degraded" the
// majority that remains while the test holds the other MONs stopped or
// paused, and "restarted" or "resumed" the full owned quorum after the
// restore.
type MonitorElectionExpectation struct {
	FSID    string                  `json:"fsid"`
	Epoch   uint32                  `json:"epoch"`
	Members []MonitorElectionMember `json:"members"`
	Quorum  []string                `json:"quorum"`
	Label   string                  `json:"label"`
}

// MonitorElectionObservation is one native quorum_status read of the
// barrier.
type MonitorElectionObservation struct {
	ObservedAt    time.Time               `json:"observed_at"`
	FSID          string                  `json:"fsid"`
	MapEpoch      uint32                  `json:"map_epoch"`
	ElectionEpoch uint64                  `json:"election_epoch"`
	Members       []MonitorElectionMember `json:"members"`
	Quorum        []string                `json:"quorum"`
	Leader        string                  `json:"leader"`
}

// MonitorElectionReceipt is the barrier's receipt: two reads at least two
// seconds apart with one election epoch and leader.
type MonitorElectionReceipt struct {
	SchemaVersion int                        `json:"schema_version"`
	RequestID     string                     `json:"request_id"`
	Expected      MonitorElectionExpectation `json:"expected"`
	First         MonitorElectionObservation `json:"first"`
	Second        MonitorElectionObservation `json:"second"`
}

// SettleMonitorElection asks the fixture for its settled-election barrier
// and returns the receipt of this request once CheckMonitorElectionReceipt
// accepts it. The quorum is sent sorted. No MON mutation is involved.
func SettleMonitorElection(ctx context.Context, control string, expected MonitorElectionExpectation) (MonitorElectionReceipt, error) {
	expected.Quorum = slices.Sorted(slices.Values(expected.Quorum))
	input, err := json.Marshal(expected)
	if err != nil {
		return MonitorElectionReceipt{}, err
	}
	id, err := requestOwnAck(ctx, control, "wait-monitor-election", "monitor-election-settled", string(input))
	if err != nil {
		return MonitorElectionReceipt{}, fmt.Errorf("native settled-election barrier (%s): %w", expected.Label, err)
	}
	data, err := os.ReadFile(filepath.Join(control, "monitor-election-settled.json"))
	if err != nil {
		return MonitorElectionReceipt{}, err
	}
	return CheckMonitorElectionReceipt(data, id, expected)
}

// CheckMonitorElectionReceipt accepts a barrier receipt only for request id
// and the expectation as sent: both reads show the expected cluster, MON map
// epoch, members and quorum, one leader inside that quorum and one election
// epoch, at least two seconds apart.
func CheckMonitorElectionReceipt(data []byte, id string, expected MonitorElectionExpectation) (MonitorElectionReceipt, error) {
	var receipt MonitorElectionReceipt
	if len(data) > 16<<10 || json.Unmarshal(data, &receipt) != nil || receipt.SchemaVersion != 1 || receipt.RequestID != id || !reflect.DeepEqual(receipt.Expected, expected) {
		return MonitorElectionReceipt{}, fmt.Errorf("native election receipt is not the one of request %s", id)
	}
	for _, observed := range []MonitorElectionObservation{receipt.First, receipt.Second} {
		if observed.FSID != expected.FSID || observed.MapEpoch != expected.Epoch || observed.ElectionEpoch == 0 || !reflect.DeepEqual(observed.Members, expected.Members) || !slices.Equal(observed.Quorum, expected.Quorum) || !slices.Contains(expected.Quorum, observed.Leader) || observed.ObservedAt.IsZero() {
			return MonitorElectionReceipt{}, fmt.Errorf("native %s election differs from the expectation: %+v", expected.Label, observed)
		}
	}
	if receipt.First.ElectionEpoch != receipt.Second.ElectionEpoch || receipt.First.Leader != receipt.Second.Leader || receipt.Second.ObservedAt.Sub(receipt.First.ObservedAt) < 2*time.Second {
		return MonitorElectionReceipt{}, fmt.Errorf("native %s election was not stable over two separated reads: %+v %+v", expected.Label, receipt.First, receipt.Second)
	}
	return receipt, nil
}

// MonitorOutage is the fixture's native read of a complete MON outage
// (integration/fixture/monitor_outage.go).
type MonitorOutage struct {
	SchemaVersion int       `json:"schema_version"`
	RequestID     string    `json:"request_id"`
	ObservedAt    time.Time `json:"observed_at"`
	Monitors      []string  `json:"monitors"`
	Outcome       string    `json:"outcome"`
	ExitCode      int       `json:"exit_code"`
	Stderr        string    `json:"stderr"`
}

// ObserveMonitorOutage asks the fixture for one native quorum read while the
// test holds every MON stopped, and returns its receipt once
// CheckMonitorOutage accepts it.
func ObserveMonitorOutage(ctx context.Context, control string, monitors []string) (MonitorOutage, error) {
	id, err := requestOwnAck(ctx, control, "verify-monitor-outage", "verify-monitor-outage-completed")
	if err != nil {
		return MonitorOutage{}, fmt.Errorf("native MON outage read: %w", err)
	}
	data, err := os.ReadFile(filepath.Join(control, "monitor-outage.json"))
	if err != nil {
		return MonitorOutage{}, err
	}
	return CheckMonitorOutage(data, id, monitors)
}

// CheckMonitorOutage accepts an outage receipt only for request id, over
// exactly the named MONs, when the native CLI reported its own connect
// timeout: no MON answered the read.
func CheckMonitorOutage(data []byte, id string, monitors []string) (MonitorOutage, error) {
	var receipt MonitorOutage
	if len(data) > 16<<10 || json.Unmarshal(data, &receipt) != nil || receipt.SchemaVersion != 1 || receipt.RequestID != id || receipt.ObservedAt.IsZero() {
		return MonitorOutage{}, fmt.Errorf("native MON outage receipt is not the one of request %s", id)
	}
	if !slices.Equal(receipt.Monitors, slices.Sorted(slices.Values(monitors))) {
		return MonitorOutage{}, fmt.Errorf("native MON outage read names MONs %v, not %v", receipt.Monitors, monitors)
	}
	if receipt.Outcome == "answered" {
		return MonitorOutage{}, errors.New("a MON answered the native quorum read during the complete outage")
	}
	if receipt.Outcome != "connect-timeout" || receipt.ExitCode != 1 || receipt.Stderr == "" {
		return MonitorOutage{}, fmt.Errorf("native MON outage read outcome %q (exit %d, stderr %q) is not a connect timeout", receipt.Outcome, receipt.ExitCode, receipt.Stderr)
	}
	return receipt, nil
}

// requestOwnAck publishes one request and waits for the acknowledgement of
// that request, and returns its request ID.
func requestOwnAck(ctx context.Context, control, request, response string, args ...string) (string, error) {
	id, err := publishRequest(control, request, nil, args)
	if err != nil {
		return "", err
	}
	ack := filepath.Join(control, fmt.Sprintf("%s.%d", response, id))
	defer func(name string) { _ = os.Remove(name) }(ack)
	if _, err := waitControl(ctx, control, ack); err != nil {
		return "", err
	}
	return strconv.FormatInt(id, 10), nil
}
