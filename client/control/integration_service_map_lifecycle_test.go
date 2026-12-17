package control_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Native holders outlive their control requests. The second registration is
// created only after the first watch's actual MON has stopped, so receiving it
// on that same watch cannot be satisfied by a buffered pre-fault snapshot.
// The fault is an orderly Stop of the watch's connected MON, not SIGKILL or an
// unprocessed-request barrier; Stop, registration, release and MON Start are
// each attempted once. A returned native shutdown is not removal: absence needs
// fresh native observations two seconds apart and a newer Go map without
// either daemon, and the stopped MON is restored to the full settled quorum.
// Before the watch's recovery is judged, a fresh MON session must read a map
// holding the second registration too; if it does not, the cell fails
// without judging the watch. Every failed read of the watch or of that
// session is reported with the Go watch's state, native observations of the
// MgrMap, the quorum, each MON's ServiceMap and sessions and the MON and MGR
// logs around the stop (the integration service map state tests), and later
// samples of a fresh MON session and of the MGR's received map
// (the integration service map samples tests), with each holder's process
// state; it names no cause. A recovered watch records the same observations.
// Each holder's lifetime cap must outlast the cell's 6-minute bound, so a
// holder never ends a registration the cell still requires.
//
//scenario:covers CLIENT to MON/MGR
//fixture:isolated cleanup kills live holders without proving their service map entries are gone; the service map is not checked
func TestCephMonServiceMapLifecycleIntegration(t *testing.T) {
	runServiceMapLifecycle(t, false)
}

// serviceMapLifecycleHoldSelector exclusively selects the held-dial variant.
const serviceMapLifecycleHoldSelector = "^TestCephMonServiceMapLifecycleFailedMonHoldIntegration$"

// The variant runs the same lifecycle and assertions with one test-only
// network condition: after the same watch has recovered, a dial to the stopped
// MON that has already failed is held until its dial context ends (the normal
// setup timeout) before the failure is returned. This makes the failed-seed
// delay deterministic. It runs only when exclusively selected, so broad rows
// keep the unmodified lifecycle as their only lifecycle cell. With ordinary
// 12-second tickets it reproduces the case where every renewal dialed the
// stopped seed first and the rotating AUTH secret behind the reclaim proof
// expired; TestRoutineRenewalPrefersAdmittedMonitor is the daemon-free check.
//
//scenario:row mon-mgr.aes256k.ip4.t-monservicemaplifecyclefailedmonhold key=aes256k service=aes256k family=4 stress=
//scenario:covers CLIENT to MON/MGR
//fixture:isolated cleanup kills live holders without proving their service map entries are gone; the service map is not checked
func TestCephMonServiceMapLifecycleFailedMonHoldIntegration(t *testing.T) {
	if selected := flag.Lookup("test.run"); selected == nil || selected.Value.String() != serviceMapLifecycleHoldSelector {
		t.Skip("held stopped-MON dial variant requires its exclusive selector " + serviceMapLifecycleHoldSelector)
	}
	runServiceMapLifecycle(t, true)
}

func runServiceMapLifecycle(t *testing.T, holdStoppedMONDials bool) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("ServiceMap lifecycle requires the disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	options := controltest.NativeOptions(t)
	var heldRole atomic.Pointer[string]
	var held atomic.Int64
	if holdStoppedMONDials {
		dial := options.DialContext
		options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			conn, err := dial(ctx, network, endpoint)
			if err == nil {
				return conn, nil
			}
			if role := heldRole.Load(); role != nil {
				if _, peer, _ := testcluster.SplitPeer(endpoint); peer == *role {
					held.Add(1)
					<-ctx.Done()
					return nil, errors.Join(err, ctx.Err())
				}
			}
			return nil, err
		}
	}
	c, err := control.Dial(ctx, options)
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
	startA, readyA := startServiceLifecycleHolder(t, ctx, controlDir, tokenA, cell)
	nativeA := waitServiceHolder(t, ctx, controlDir, tokenA, "registered A", func(r nativeServiceHolderReceipt) bool {
		return serviceHolderPresent(r, readyA) && r.Holder != nil && r.Holder.Alive
	})
	// One cursor follows the stream through every phase.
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
	stopped, restartAttempted := false, false
	defer func() {
		if !stopped {
			return
		}
		restore, stop := context.WithTimeout(context.Background(), 180*time.Second)
		defer stop()
		if !restartAttempted {
			// Consume ownership before sending: an uncertain start must not be
			// retried, nor may a later quorum-read failure replay it.
			restartAttempted = true
			if err := testcluster.ControlDaemon(restore, controlDir, "start", "mon", name); err != nil {
				t.Error("restore stopped watch MON", err)
				return
			}
		}
		if err := serviceLifecycleQuorum(restore, controlDir, initial); err != nil {
			t.Error("restore full native quorum", err)
		}
	}()
	// Ownership precedes the request: an uncertain stop still needs restoration.
	cell.since = time.Now().Add(-serviceLifecycleLogLead)
	stopped = true
	if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mon", name); err != nil {
		t.Fatal("stop watch's MON", err)
	}
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("stopped MON connection did not end", ctx.Err())
	}
	if err := waitServiceLifecycleSource(ctx, c, watch, old); err != nil {
		t.Fatal(err)
	}
	if holdStoppedMONDials {
		heldRole.Store(&role)
		defer func() { t.Logf("held failed dials to stopped %s: %d", role, held.Load()) }()
	}
	// The native holder must remain alive through the real stop/recovery.
	heldA, err := observeNativeServiceHolder(ctx, controlDir, tokenA, "observe")
	if err != nil || !serviceHolderPresent(heldA, readyA) || heldA.Holder == nil || !heldA.Holder.Alive {
		t.Fatal("A was not held across connected-MON recovery", err)
	}
	startB, readyB := startServiceLifecycleHolder(t, ctx, controlDir, tokenB, cell)
	nativeB := waitServiceHolder(t, ctx, controlDir, tokenB, "post-recovery B", func(r nativeServiceHolderReceipt) bool {
		return serviceHolderPresent(r, readyB) && r.Holder != nil && r.Holder.Alive
	})
	wantRecovered := func(m control.ServiceMap) bool {
		return m.Epoch > first.Epoch && serviceLifecyclePresent(m, heldA, readyA) && serviceLifecyclePresent(m, nativeB, readyB)
	}
	// Precondition of the recovery assertion: B is in the map the MGR last
	// received from a MON (`service dump`), and a fresh session, independent
	// of the watch, must read a MON map holding it too. Nothing else changes
	// the map between the stop and B's registration (DaemonServer marks its
	// pending map dirty only on a registration or removal), so it is the first
	// change a MON can publish after the stop. A fresh session that does not
	// read it is reported with its samples; the watch is not judged and no
	// cause is named.
	if _, ok, err := serviceLifecycleMonMap(t, ctx, 120*time.Second, wantRecovered); err != nil || !ok {
		samples := cell.report(t, "failed-precondition", tokenB, serviceLifecycleSamples{Watch: cell.cursor.last, Ended: time.Now()}, wantRecovered)
		t.Fatalf("precondition after the mon.%s stop: a fresh MON session did not read a map holding registered holder B within 120 s (%v); the Go watch is not judged; %s", name, err, samples)
	}
	recovered := cell.read(t, ctx, "failed-recovery", tokenB, wantRecovered)
	// The same observations after a recovery, for comparison with a failure.
	t.Logf("after the watch recovered: %s; %s", cell.goState(), cell.nativeState(t, "recovered"))
	if c.Snapshot().GlobalID != initial.GlobalID || c.Snapshot().FSID != initial.FSID {
		t.Fatal("client identity changed across watch recovery")
	}
	t.Logf("same watch recovered after orderly mon.%s stop: Go epochs=%d->%d native epochs=%d/%d holders GID=%d/%d", name, first.Epoch, recovered.Epoch, *heldA.View.Epoch, *nativeB.View.Epoch, readyA.GID, readyB.GID)

	releasedAt := time.Now()
	for _, token := range []string{tokenA, tokenB} {
		r, err := observeNativeServiceHolder(ctx, controlDir, token, "release")
		if err != nil || r.State != "released" || r.Exited == nil || r.Exited.Reason != "released" || !r.Exited.ShutdownReturned {
			t.Fatal("native holder release did not return a released shutdown", err)
		}
	}
	absenceCtx, stopAbsence := context.WithTimeout(ctx, 120*time.Second)
	defer stopAbsence()
	var nativeAbsent [2]nativeServiceHolderReceipt
	for i, token := range []string{tokenA, tokenB} {
		var since time.Time
		nativeAbsent[i] = waitServiceHolder(t, absenceCtx, controlDir, token, "stable native removal", func(r nativeServiceHolderReceipt) bool {
			if !serviceHolderAbsent(r) {
				since = time.Time{}
				return false
			}
			if since.IsZero() {
				since = time.Now()
			}
			return time.Since(since) >= 2*time.Second
		})
	}
	removed := cell.read(t, absenceCtx, "failed-removal", tokenB, func(m control.ServiceMap) bool {
		return serviceLifecycleAbsent(m, recovered.Epoch, startA.Daemon, startB.Daemon)
	})
	for _, token := range []string{tokenA, tokenB} {
		r, err := observeNativeServiceHolder(ctx, controlDir, token, "cleanup")
		if err != nil || !serviceHolderRestored(r) || r.Holder == nil || r.Holder.Alive {
			t.Fatal("released holder baseline was not restored without a kill", err)
		}
	}
	restartAttempted = true
	if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mon", name); err != nil {
		t.Fatal("restart watch MON", err)
	}
	if err := serviceLifecycleQuorum(ctx, controlDir, initial); err != nil {
		t.Fatal(err)
	}
	stopped = false
	t.Logf("bounded removal: Go epoch=%d native epochs=%d/%d elapsed=%s; holders absent, no kill, full native quorum restored", removed.Epoch, *nativeAbsent[0].View.Epoch, *nativeAbsent[1].View.Epoch, time.Since(releasedAt))
}

func serviceLifecycleToken(t *testing.T) string {
	t.Helper()
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", token)
}

// startServiceLifecycleHolder starts one holder of the cell. The holder ends
// its registration by itself once its lifetime cap has passed, and its clock
// starts after the start request (tools/service_map_holder_oracle.py), so it
// stays registered until at least the request plus the cap. The cell judges
// both registrations up to the end of ctx; a cap that could end first would
// let the holder's own exit remove an entry the recovery predicate requires,
// and no later map could then satisfy it.
func startServiceLifecycleHolder(t *testing.T, ctx context.Context, controlDir, token string, cell *serviceLifecycleCell) (nativeServiceHolderReceipt, nativeServiceHolderReady) {
	t.Helper()
	requested := time.Now()
	r, err := observeNativeServiceHolder(ctx, controlDir, token, "start")
	if err != nil {
		t.Fatal("start native holder", err)
	}
	ready, err := serviceHolderReady(r)
	if err != nil {
		t.Fatal(err)
	}
	cell.holders = append(cell.holders, token)
	if err := serviceLifecycleHolderOutlives(ctx, requested, ready); err != nil {
		t.Fatal(err)
	}
	return r, ready
}

// serviceLifecycleHolderOutlives reports a holder whose lifetime cap, counted
// from its start request, may end before ctx does.
func serviceLifecycleHolderOutlives(ctx context.Context, requested time.Time, ready nativeServiceHolderReady) error {
	deadline, ok := ctx.Deadline()
	if expires := requested.Add(time.Duration(ready.LifetimeSeconds) * time.Second); !ok || !expires.After(deadline) {
		return fmt.Errorf("holder lifetime cap of %d s from %s may end before the cell's bound %s", ready.LifetimeSeconds,
			requested.UTC().Format(time.RFC3339Nano), deadline.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

func serviceLifecyclePresent(m control.ServiceMap, r nativeServiceHolderReceipt, ready nativeServiceHolderReady) bool {
	if !serviceHolderPresent(r, ready) || m.Epoch == 0 || len(m.Raw) == 0 {
		return false
	}
	d, found := m.Services[r.Service].Daemons[r.Daemon]
	return found && d.GID == ready.GID && d.StartEpoch > 0 && d.StartEpoch <= m.Epoch &&
		d.Metadata["ceph_msgr_role"] == "holder" && d.Metadata["ceph_msgr_daemon"] == r.Daemon &&
		(m.Epoch != *r.View.Epoch || r.View.Entry.StartEpoch != nil && d.StartEpoch == *r.View.Entry.StartEpoch)
}

func serviceLifecycleAbsent(m control.ServiceMap, previous uint32, daemons ...string) bool {
	if m.Epoch <= previous || len(m.Raw) == 0 {
		return false
	}
	for _, name := range daemons {
		if _, found := m.Services["ceph-msgr"].Daemons[name]; found {
			return false
		}
	}
	return true
}

func waitServiceLifecycleMap(t *testing.T, ctx context.Context, watch *control.ServiceMapStream, accept func(control.ServiceMap) bool) control.ServiceMap {
	t.Helper()
	for {
		m, err := watch.Next(ctx)
		if err != nil {
			t.Fatal("ServiceMap lifecycle wait", err)
		}
		if accept(m) {
			return m
		}
	}
}

// waitServiceLifecycleSource takes the core from c, the client that opened
// watch: WatchOf reads the stream's state and runs only under Core.Mu.
func waitServiceLifecycleSource(ctx context.Context, c *control.Client, watch *control.ServiceMapStream, old *messenger.Session) error {
	core := client.Of(c)
	for {
		core.Mu.Lock()
		view := control.WatchOf(watch)
		current := view.SlotHeld && view.Source != nil && view.Source != old && core.Mon == view.Source && core.MonReady && view.Terminal == nil
		changed := core.Changed
		core.Mu.Unlock()
		if current {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("same watch did not register on a different admitted MON: %w", ctx.Err())
		case <-changed:
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// The fixture's existing native barrier verifies the authenticated monmap and
// full owned quorum at one unchanged election epoch over two separated reads.
func serviceLifecycleQuorum(ctx context.Context, controlDir string, initial control.State) error {
	quorum := make([]string, len(initial.Monitor.Members))
	for i, m := range initial.Monitor.Members {
		quorum[i] = m.Name
	}
	slices.Sort(quorum)
	type expectation struct {
		FSID    string                  `json:"fsid"`
		Epoch   uint32                  `json:"epoch"`
		Members []control.MonitorMember `json:"members"`
		Quorum  []string                `json:"quorum"`
		Label   string                  `json:"label"`
	}
	expected := expectation{initial.FSID.String(), initial.Monitor.MapEpoch, initial.Monitor.Members, quorum, "restarted"}
	input, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	if err := testcluster.RequestControl(ctx, controlDir, "wait-monitor-election", "monitor-election-settled", string(input)); err != nil {
		return err
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "monitor-election-settled.json"))
	var receipt struct {
		SchemaVersion int             `json:"schema_version"`
		Expected      json.RawMessage `json:"expected"`
		First, Second struct {
			FSID          string                  `json:"fsid"`
			MapEpoch      uint32                  `json:"map_epoch"`
			Members       []control.MonitorMember `json:"members"`
			Quorum        []string                `json:"quorum"`
			ElectionEpoch uint64                  `json:"election_epoch"`
			ObservedAt    time.Time               `json:"observed_at"`
		}
	}
	if err != nil || len(data) > 16<<10 || json.Unmarshal(data, &receipt) != nil || receipt.SchemaVersion != 1 {
		return errors.New("missing bounded native quorum receipt")
	}
	var observedExpected expectation
	if json.Unmarshal(receipt.Expected, &observedExpected) != nil || !reflect.DeepEqual(observedExpected, expected) {
		return errors.New("native quorum receipt expectation differs")
	}
	for _, r := range []int{0, 1} {
		observation := receipt.First
		if r == 1 {
			observation = receipt.Second
		}
		if observation.FSID != initial.FSID.String() || observation.MapEpoch != initial.Monitor.MapEpoch || !reflect.DeepEqual(observation.Members, initial.Monitor.Members) || !slices.Equal(observation.Quorum, quorum) || observation.ElectionEpoch == 0 || observation.ObservedAt.IsZero() {
			return errors.New("native quorum observation differs from owned topology")
		}
	}
	if receipt.First.ElectionEpoch != receipt.Second.ElectionEpoch || receipt.Second.ObservedAt.Sub(receipt.First.ObservedAt) < 2*time.Second {
		return errors.New("native quorum was not stable over two separated observations")
	}
	return nil
}
