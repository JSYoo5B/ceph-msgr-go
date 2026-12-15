package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func controlFixtureMonitors(ctx context.Context, control string, start bool) error {
	request, response := "stop-mons", "mons-stopped"
	if start {
		request, response = "start-mons", "mons-started"
	}
	return testcluster.RequestControl(ctx, control, request, response)
}

// nativeQuorum asks the fixture's settled-election barrier for the quorum of
// the named MONs over the client's last authenticated MON map (members and
// epoch), and returns its receipt.
func nativeQuorum(ctx context.Context, c *control.Client, control, label string, quorum []string) (testcluster.MonitorElectionReceipt, error) {
	state := c.Snapshot()
	expected := testcluster.MonitorElectionExpectation{FSID: state.FSID.String(), Epoch: state.Monitor.MapEpoch, Quorum: quorum, Label: label}
	for _, m := range state.Monitor.Members {
		expected.Members = append(expected.Members, testcluster.MonitorElectionMember{Name: m.Name, Rank: m.Rank})
	}
	return testcluster.SettleMonitorElection(ctx, control, expected)
}

// monitorNames are the members of the client's last authenticated MON map.
func monitorNames(c *control.Client) []string {
	var names []string
	for _, m := range c.Snapshot().Monitor.Members {
		names = append(names, m.Name)
	}
	return names
}

func fixtureRecoveryRead(ctx context.Context, c *control.Client, mgr bool) error {
	call, prefix := c.MonCommand, "status"
	if mgr {
		call, prefix = c.MgrCommand, "pg stat"
	}
	command, _ := json.Marshal(map[string]string{"prefix": prefix, "format": "json"})
	for {
		result, err := call(ctx, ceph.Command{JSON: command})
		if err == nil {
			if result.Code != 0 || !json.Valid(result.Data) {
				return fmt.Errorf("invalid %s output after quorum recovery", prefix)
			}
			return nil
		}
		if !testcluster.IsRecoveryError(err, control.ErrManagerChanged, messenger.ErrKeepaliveTimeout, messenger.ErrRetired) {
			return err
		}
		// This is a read-only oracle. Mutations are never retried by this
		// helper or by the product's session recovery.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// All three MONs are stopped and started again, three times. While no MON is
// reachable, MonCommand, MgrCommand, MonTell, MgrTell, MonTellTo and MgrTellTo
// each end by their deadline without an unknown outcome: every channel first
// waits for an admitted MON, and exact-name targets are resolved from maps
// that need one, so the running manager is never reached.
//
// The stock MONs are observed natively in each cycle: the full quorum, its
// leader and election epoch before the stop; while every MON is stopped, a
// native quorum read through all of them that no MON answers; and after the
// restart, the full quorum again in a later election at the same MON map
// epoch.
//
//scenario:row mon-mgr.aes.ip4.crc.host.t-suite-afb7b2 key=aes service=aes mode=crc family=4 stress= runtime=host test_run=^TestCeph(CompleteMonitorOutage|NamedMonitorTell|NamedManagerTell)Integration$
//scenario:row mon-mgr.aes256k.ip4.host.t-suite-afb7b2 key=aes256k service=aes256k family=4 stress= runtime=host test_run=^TestCeph(CompleteMonitorOutage|NamedMonitorTell|NamedManagerTell)Integration$
//scenario:covers CLIENT to MON/MGR
//scenario:covers Daemon-to-daemon
//fixture:shareable stops and starts all MONs 3 times; start waits for 3-MON quorum and an MGR read succeeds after each
func TestCephCompleteMonitorOutageIntegration(t *testing.T) {
	baseline := runtime.NumGoroutine()
	c, ctx := fixtureClient(t, 4*time.Minute)
	control := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if err := fixtureRecoveryRead(ctx, c, true); err != nil {
		t.Fatal(err)
	}
	for cycle := 0; cycle < 3; cycle++ {
		client.Of(c).Mu.Lock()
		old, manager := client.Of(c).Mon, client.Of(c).MgrMap.Name
		client.Of(c).Mu.Unlock()
		if manager == "" {
			t.Fatal("no active manager name before the outage")
		}
		names := monitorNames(c)
		baseline, err := nativeQuorum(ctx, c, control, "baseline", names)
		if err != nil {
			t.Fatal("native quorum before the outage", err)
		}
		if err := controlFixtureMonitors(ctx, control, false); err != nil {
			t.Fatal("stop all MONs", err)
		}
		select {
		case <-old.Done():
		case <-ctx.Done():
			t.Fatal("old MON session remained open", ctx.Err())
		}
		outage, err := testcluster.ObserveMonitorOutage(ctx, control, names)
		if err != nil {
			t.Fatal("native read during the complete MON outage", err)
		}
		// With no MON reachable, every command channel of the client waits
		// for MON admission and ends with the caller's deadline: known not to
		// have been sent. That includes both manager channels while the
		// manager itself is still running, and both exact-name Tells, whose
		// target is resolved from maps that need an admitted MON.
		status, version := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}, ceph.Command{JSON: []byte(`{"prefix":"version","format":"json"}`)}
		for _, api := range []struct {
			name string
			call func(context.Context) (ceph.Result, error)
		}{
			{"MonCommand", func(ctx context.Context) (ceph.Result, error) { return c.MonCommand(ctx, status) }},
			{"MgrCommand", func(ctx context.Context) (ceph.Result, error) { return c.MgrCommand(ctx, status) }},
			{"MonTell", func(ctx context.Context) (ceph.Result, error) { return c.MonTell(ctx, version) }},
			{"MgrTell", func(ctx context.Context) (ceph.Result, error) { return c.MgrTell(ctx, version) }},
			{"MonTellTo", func(ctx context.Context) (ceph.Result, error) { return c.MonTellTo(ctx, "b", version) }},
			{"MgrTellTo", func(ctx context.Context) (ceph.Result, error) { return c.MgrTellTo(ctx, manager, version) }},
		} {
			short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			result, err := api.call(short)
			cancel()
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &unknown) || result.Code != 0 || result.Message != "" || len(result.Data) != 0 {
				t.Fatal("untransmitted outage wait has incorrect result", api.name, err)
			}
		}
		waiting := make(chan error, 2)
		for _, mgr := range []bool{false, true} {
			go func(mgr bool) { waiting <- fixtureRecoveryRead(ctx, c, mgr) }(mgr)
		}
		// Keep the operation contexts alive while the cluster has no MONs.
		select {
		case err := <-waiting:
			t.Fatal("request returned before MONs restarted", err)
		case <-time.After(100 * time.Millisecond):
		}
		if err := controlFixtureMonitors(ctx, control, true); err != nil {
			t.Fatal("restart all MONs", err)
		}
		for i := 0; i < cap(waiting); i++ {
			select {
			case err := <-waiting:
				if err != nil {
					t.Fatal("command after complete MON outage", err)
				}
			case <-ctx.Done():
				t.Fatal("restarted MONs did not release callers", ctx.Err())
			}
		}
		restored, err := nativeQuorum(ctx, c, control, "restarted", names)
		if err != nil || restored.First.ElectionEpoch <= baseline.Second.ElectionEpoch {
			t.Fatal("native quorum after the complete MON outage", baseline.Second.ElectionEpoch, restored.First.ElectionEpoch, err)
		}
		t.Logf("complete MON outage/recovery cycle=%d passed; native: election %d leader %s, outage read %s (exit=%d, %q), election %d leader %s, MON map %d",
			cycle+1, baseline.Second.ElectionEpoch, baseline.Second.Leader, outage.Outcome, outage.ExitCode, outage.Stderr, restored.Second.ElectionEpoch, restored.Second.Leader, restored.Second.MapEpoch)
	}
	_ = c.Close()
	if after := runtime.NumGoroutine(); after > baseline+4 {
		t.Errorf("workers remain after quorum recovery: before=%d after=%d", baseline, after)
	}
}
