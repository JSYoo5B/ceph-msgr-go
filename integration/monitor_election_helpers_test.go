package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// Keep the Go map-wait assertion separate from this native control barrier.
// No MON mutation is retried and no unreachable member enters mon_host.
func waitNativeMonitorElection(t *testing.T, ctx context.Context, c *cephmsgr.Client, control, label string, state cephmsgr.MonitorState, quorumMembers []cephmsgr.MonitorMember) {
	t.Helper()
	summary, err := settleNativeMonitorElection(ctx, c, control, label, state, quorumMembers)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(summary)
}

// settleNativeMonitorElection asks the fixture for its settled-election
// barrier (the expected monmap and the same election epoch and leader twice,
// at least 2 s apart, before fresh clients; ceph-testcontainers-go v0.3.0
// "Daemon controls") and checks the receipt. It returns an error instead of
// failing so that a cleanup can use it.
func settleNativeMonitorElection(ctx context.Context, c *cephmsgr.Client, control, label string, state cephmsgr.MonitorState, quorumMembers []cephmsgr.MonitorMember) (string, error) {
	receipt, err := nativeMonitorElection(ctx, c, control, label, state, quorumMembers)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s: native election epoch %d leader %s stable over %s with MON map %d and owned quorum %v", label, receipt.Second.ElectionEpoch, receipt.Second.Leader, receipt.Second.ObservedAt.Sub(receipt.First.ObservedAt), state.MapEpoch, receipt.Expected.Quorum), nil
}

// nativeMonitorElection is settleNativeMonitorElection's receipt, for a
// test that compares the election epoch and leader across phases.
func nativeMonitorElection(ctx context.Context, c *cephmsgr.Client, control, label string, state cephmsgr.MonitorState, quorumMembers []cephmsgr.MonitorMember) (testcluster.MonitorElectionReceipt, error) {
	expected := testcluster.MonitorElectionExpectation{FSID: c.Snapshot().FSID.String(), Epoch: state.MapEpoch, Label: label}
	for _, member := range state.Members {
		expected.Members = append(expected.Members, testcluster.MonitorElectionMember{Name: member.Name, Rank: member.Rank})
	}
	for _, member := range quorumMembers {
		expected.Quorum = append(expected.Quorum, member.Name)
	}
	return testcluster.SettleMonitorElection(ctx, control, expected)
}

// monitorPhases checks the native elections of one MON fault: the degraded
// quorum is a later election than the baseline, led by a MON other than the
// one the test stopped or paused when that one led, and the restored quorum
// is a later election again. The MON map epoch is the one each barrier
// required.
func monitorPhases(baseline, degraded, restored testcluster.MonitorElectionReceipt, faulted string) error {
	if slices.Contains(degraded.Second.Quorum, faulted) || degraded.Second.Leader == faulted {
		return fmt.Errorf("native degraded quorum %v led by %s still includes the faulted MON %s", degraded.Second.Quorum, degraded.Second.Leader, faulted)
	}
	if !(baseline.Second.ElectionEpoch < degraded.First.ElectionEpoch && degraded.Second.ElectionEpoch < restored.First.ElectionEpoch) {
		return fmt.Errorf("native election epochs did not advance across the fault: baseline %d, degraded %d, restored %d", baseline.Second.ElectionEpoch, degraded.Second.ElectionEpoch, restored.Second.ElectionEpoch)
	}
	return nil
}

// fixtureUnusableFile marks a disposable fixture that a cleanup could not
// return to a settled state. Later tests fail as a fixture error instead of
// timing out on admissions during an unsettled election.
const fixtureUnusableFile = "fixture-unusable.json"

func markFixtureUnusable(t *testing.T, control, reason string) {
	t.Helper()
	data, _ := json.Marshal(map[string]string{"test": t.Name(), "reason": reason})
	if err := os.WriteFile(filepath.Join(control, fixtureUnusableFile), data, 0644); err != nil {
		t.Error("mark fixture unusable", err)
	}
}

func requireUsableFixture(t *testing.T, control string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(control, fixtureUnusableFile))
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	t.Fatalf("fixture error: an earlier cleanup left this disposable fixture unusable: %s %v", data, err)
}
