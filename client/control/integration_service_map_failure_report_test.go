package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// serviceMapFailureReportSelector exclusively selects the failure-report
// control.
const serviceMapFailureReportSelector = "^TestCephMonServiceMapLifecycleFailureReportIntegration$"

// TestCephMonServiceMapLifecycleFailureReportIntegration is the control of
// the ServiceMap lifecycle cell's failure report: the report must hold its
// independent observations when a lifecycle read actually fails on a live
// cluster, not only in the cluster-free tests of its formatting.
//
// The control runs the cell's opening as TestCephMonServiceMapLifecycleIntegration
// does: holder A registered and read on the watch, the watch's MON stopped
// and the same watch registered on another MON. It then stops the MGRs'
// ticks, which send their reports and beacons, while they keep serving
// clients, and lets the MONs keep the silent MGRs, so no report carries
// a newer ServiceMap to a MON, and starts holder B. B registers with the
// active MGR, but no MON publishes it. The cell's recovery read, a newer map
// holding A and B, therefore fails, at the control's own 45-second bound
// instead of the cell's 6 minutes. The
// control requires that failure, takes the cell's report through the same
// code as a failed lifecycle read (serviceLifecycleCell.collect) and requires
// that the report holds:
//
//   - the Go watch registered on the MON it moved to, no terminal state, the
//     client's global ID, and the cursor at the last epoch the watch
//     delivered;
//   - holders A and B each observed alive, A listed with its own GID and B
//     absent in the MGR's received map (`service dump`), and that map
//     sampled; B in the active MGR's pending map (`service status`) before
//     the read and after the report;
//   - an available MgrMap with an owned active MGR, and the quorum without
//     the stopped MON;
//   - each MON's ServiceMap read bound to that MON: the stopped MON's read
//     unavailable or unattributed, each other MON's attributed, at the
//     watch's cursor epoch, holding A and not B; the Go client's session on
//     the MON its watch is registered on;
//   - every MON and MGR log window, read and not truncated, from before the
//     stop through the failed read: the stopped MON's shutdown, an election,
//     and the "pgmap v<N>" cluster-log entry the active MGR writes with each
//     report, in its own window and as the running MONs logged it, up to
//     the freeze and none after it;
//   - no client key, key-like or hex-dumped material in the report or in the
//     retained receipt.
//
// The control is a check of the report, not a reproduction or explanation of
// any lifecycle failure, and it changes nothing in the lifecycle cell's
// assertions or bounds. The stopped MON is then started and the full
// quorum restored; the MGRs are restarted, since a tick already scheduled an
// hour ahead stays scheduled, until both are back in an available MgrMap;
// and the options are unset and read back. It runs only when exclusively
// selected.
//
// It starts with Reef: the MonClient of Quincy has no mon_client_target_rank,
// so no native ServiceMap read there can be attributed to one MON.
//
//ceph:cluster since=18
//scenario:covers CLIENT to MON/MGR
func TestCephMonServiceMapLifecycleFailureReportIntegration(t *testing.T) {
	if selected := flag.Lookup("test.run"); selected == nil || selected.Value.String() != serviceMapFailureReportSelector {
		t.Skip("failure-report control requires its exclusive selector " + serviceMapFailureReportSelector)
	}
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("failure-report control requires the disposable fixture")
	}
	encodedKey, err := os.ReadFile(os.Getenv("CEPH_MSGR_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	initial := c.Snapshot()
	watch, err := c.WatchServiceMap(ctx, control.ServiceMapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(watch)
	cell := &serviceLifecycleCell{client: c, watch: watch, control: controlDir, since: time.Now()}

	tokenA := serviceLifecycleToken(t)
	tokenB := serviceLifecycleToken(t)
	for _, token := range []string{tokenA, tokenB} {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
			defer stop()
			r, err := observeNativeServiceHolder(cleanup, controlDir, token, "cleanup")
			if err != nil {
				t.Error("native holder cleanup", err)
				return
			}
			if r.Holder != nil && r.Holder.Alive && !r.Killed {
				t.Error("native holder survived cleanup")
			}
			t.Logf("holder cleanup state=%s killed=%t restored=%v", r.State, r.Killed, r.Restored != nil && *r.Restored)
		})
	}
	_, readyA := startServiceLifecycleHolder(t, ctx, controlDir, tokenA, cell)
	nativeA := waitServiceHolder(t, ctx, controlDir, tokenA, "registered A", func(r nativeServiceHolderReceipt) bool {
		return serviceHolderPresent(r, readyA) && r.Holder != nil && r.Holder.Alive
	})
	first := cell.read(t, ctx, "failed-registration", tokenA, func(m control.ServiceMap) bool {
		return serviceLifecyclePresent(m, nativeA, readyA)
	})
	client.Of(c).Mu.Lock()
	old := control.WatchOf(watch).Source
	client.Of(c).Mu.Unlock()
	if old == nil || old.Err() != nil {
		t.Fatal("watch has no live registered MON source")
	}
	_, role, err := testcluster.SplitPeer(old.RemoteAddr().String())
	name := strings.TrimPrefix(role, "mon.")
	if err != nil || !slices.Contains([]string{"a", "b", "c"}, name) {
		t.Fatal("watch source is not an owned MON", role, err)
	}

	// Each restoration step is owned before its request is sent: an
	// uncertain request still needs it.
	stopped, frozen := false, false
	var freeze serviceMapReportFreeze
	var managers []string
	// The stopped MON is started first, before a restarted MGR container
	// could take its address. The MGRs are then restarted, since a tick
	// already scheduled an hour ahead stays scheduled, and the options are
	// unset last, on the restarted processes too.
	defer func() {
		restore, stop := context.WithTimeout(context.Background(), 6*time.Minute)
		defer stop()
		if stopped {
			if err := testcluster.ControlDaemon(restore, controlDir, "start", "mon", name); err != nil {
				t.Error("restore stopped watch MON", err)
			} else if err := restoredServiceQuorum(restore, controlDir, initial); err != nil {
				t.Error("restore full native quorum", err)
			}
		}
		if frozen {
			if err := serviceFailureReportRestartManagers(restore, c, controlDir, managers); err != nil {
				t.Error("restore the MGRs", err)
			}
			token := serviceLifecycleToken(t)
			if err := testcluster.RequestControl(restore, controlDir, "service-map-report-freeze", "service-map-report-freeze-completed", token, "off"); err != nil {
				t.Error("unset the report freeze", err)
			} else if r, err := readServiceMapReportFreeze(controlDir, token); err != nil {
				t.Error(err)
			} else {
				t.Logf("report freeze off: %s", r)
				if err := r.unset(freeze, name); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	cell.since = time.Now().Add(-serviceLifecycleLogLead)
	stopped = true
	stopStarted := time.Now()
	if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mon", name); err != nil {
		t.Fatal("stop watch's MON", err)
	}
	stopEnded := time.Now()
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("stopped MON connection did not end", ctx.Err())
	}
	if err := waitServiceLifecycleSource(ctx, c, watch, old); err != nil {
		t.Fatal(err)
	}
	client.Of(c).Mu.Lock()
	current := control.WatchOf(watch).Source
	client.Of(c).Mu.Unlock()
	_, currentRole, err := testcluster.SplitPeer(current.RemoteAddr().String())
	if err != nil || currentRole == role {
		t.Fatal("watch did not move to another owned MON", currentRole, err)
	}
	heldA, err := observeNativeServiceHolder(ctx, controlDir, tokenA, "observe")
	if err != nil || !serviceHolderPresent(heldA, readyA) || heldA.Holder == nil || !heldA.Holder.Alive {
		t.Fatal("A was not held across connected-MON recovery", err)
	}

	frozen = true
	freezeToken := serviceLifecycleToken(t)
	if err := testcluster.RequestControl(ctx, controlDir, "service-map-report-freeze", "service-map-report-freeze-completed", freezeToken, "on"); err != nil {
		t.Fatal("freeze the MGR reports", err)
	}
	freeze, err = readServiceMapReportFreeze(controlDir, freezeToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("report freeze on: %s", freeze)
	// A freeze refused for the uptime of the host changed no daemon.
	frozen = len(freeze.Daemons) != 0
	managers = freeze.managers()
	settle, err := freeze.applied(name)
	if err != nil {
		t.Fatal(err)
	}
	// A tick scheduled with the former period may still send one report.
	select {
	case <-time.After(settle):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	frozenAt := time.Now()
	startB, readyB := startServiceLifecycleHolder(t, ctx, controlDir, tokenB, cell)
	// B's registration itself, not only its start receipt: the active MGR
	// holds B in its pending ServiceMap before the read begins.
	pendingB, err := serviceFailureReportPending(ctx, t, controlDir, startB.Daemon, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("B registered at the active MGR: %s", pendingB)
	want := func(m control.ServiceMap) bool {
		return m.Epoch > first.Epoch && serviceLifecyclePresent(m, heldA, readyA) && serviceLifecycleListed(m, startB.Service, startB.Daemon, readyB.GID)
	}
	read, stopRead := context.WithTimeout(ctx, 45*time.Second)
	m, samples, err := cell.cursor.read(func() (control.ServiceMap, error) { return watch.Next(read) }, want)
	stopRead()
	if err == nil {
		t.Fatalf("the watch read e%d holding A and B while the MGRs' MON messages were dropped; the control did not fail", m.Epoch)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the failing read ended with %v, not its bound", err)
	}
	report := cell.collect(t, "failed-recovery", tokenB, *samples, want)
	// The text a failed lifecycle read would print.
	t.Logf("ServiceMap lifecycle watch: %v; %s", err, report)
	summary, err := serviceFailureReportHeld(report, serviceFailureReportWant{
		Stopped: name, Watch: strings.TrimPrefix(currentRole, "mon."), Members: initial.Monitor.Members, GlobalID: initial.GlobalID,
		Cursor: samples.Watch, HolderA: nativeA.Daemon, HolderB: startB.Daemon, ReadyA: readyA, Managers: managers,
		StopStarted: stopStarted, StopEnded: stopEnded, Frozen: frozenAt, Failed: samples.Ended,
	})
	t.Logf("failure report control: %s", summary)
	if err != nil {
		t.Fatal(err)
	}
	// B was still registered at the active MGR when the report was taken:
	// the read failed on an unpublished registration, not a lost one.
	if pendingB, err = serviceFailureReportPending(ctx, t, controlDir, startB.Daemon, 0); err != nil {
		t.Fatal(err)
	}
	t.Logf("B still registered at the active MGR after the report: %s", pendingB)
	var receipt json.RawMessage
	if err := readNativeReceiptFile(filepath.Join(controlDir, "service-map-lifecycle-state.json"), 32<<20, errors.New("service map receipt exceeds size limit"), &receipt); err != nil {
		t.Fatal(err)
	}
	if err := serviceFailureReportSecretFree(strings.TrimSpace(string(encodedKey)), report.String(), string(receipt)); err != nil {
		t.Fatal(err)
	}
}
