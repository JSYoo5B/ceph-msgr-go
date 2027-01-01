package mgr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// mgrOptions are the MGR daemon options of f's options.
func mgrOptions(f *daemontest.FakeMon) Options {
	o := f.Options()
	return Options{Monitors: o.Monitors, Identity: o.Identity, Key: o.Key, ConnectTimeout: o.ConnectTimeout,
		KeepaliveInterval: o.KeepaliveInterval, KeepaliveTimeout: o.KeepaliveTimeout, DialContext: o.DialContext}
}

func testMonitor(t *testing.T, d *Daemon) *MonitorSession {
	t.Helper()
	m, err := d.Monitor(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	return m
}
func nextEvent(t *testing.T, d *Daemon) MapEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	event, err := testMonitor(t, d).Next(ctx)
	if err != nil || event.MgrMap == nil {
		t.Fatal(event, err)
	}
	return *event.MgrMap
}

func waitDaemon(t *testing.T, d *Daemon, ok func(State) bool) State {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		state := d.State()
		if ok(state) {
			return state
		}
		if time.Now().After(deadline) {
			t.Fatalf("daemon state did not settle: %+v", state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMgrDaemonRejectsNonManagerIdentityBeforeDialing(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	options := mgrOptions(f)
	var dialed atomic.Bool
	options.DialContext = func(context.Context, string, string) (net.Conn, error) {
		dialed.Store(true)
		return nil, errors.New("dialed")
	}
	for _, identity := range []string{"client.x", "mgr.", "osd.1", "x"} {
		options.Identity = identity
		if d, err := Dial(context.Background(), options); err == nil || d != nil {
			t.Fatal("accepted identity", identity)
		}
	}
	if dialed.Load() {
		t.Fatal("dialed before refusing the identity")
	}
}

func TestMgrDaemonIdentityTicketsBeaconAndMapRoles(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(context.Background(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	c := f.Next(t)
	identity := d.Identity()
	if identity != (presence.Identity{Entity: "mgr.x", Name: "x", GlobalID: 4242, FSID: ceph.FSID{0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}}) {
		t.Fatal("identity", identity)
	}
	f.Mu.Lock()
	supported := f.Idents[0].Supported
	hello := append([]uint8(nil), f.Hello...)
	f.Mu.Unlock()
	if supported != policy.MgrMonSupported {
		t.Fatal("MGR MON features", supported)
	}
	if !reflect.DeepEqual(hello, []uint8{0x10}) {
		t.Fatal("HELLO did not name the MGR entity type", hello)
	}
	state := d.State()
	var services []string
	for _, ticket := range state.Tickets {
		services = append(services, ticket.Service)
	}
	if !reflect.DeepEqual(services, []string{"auth", "mon", "osd", "mds", "mgr"}) {
		t.Fatal("native MgrStandby ticket set", services)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	keys, err := d.WaitRotatingKeys(ctx, 0)
	if err != nil || len(keys.Keys) != 3 || keys.Keys[0].ID != 5 || keys.Keys[2].ID != 7 || keys.MaxVersion != 7 || keys.Generation != 1 || keys.MonitorGeneration != 1 {
		t.Fatal("rotating keys", keys, err)
	}
	if _, ok := d.core.RotatingKey(6); !ok {
		t.Fatal("held rotating key 6 not found")
	}
	if _, ok := d.core.RotatingKey(8); ok {
		t.Fatal("unknown rotating ID found")
	}
	if err := testMonitor(t, d).SendBeacon(ctx, Beacon{Metadata: map[string]string{"k": "v"}}); err != nil {
		t.Fatal(err)
	}
	advertised := []ceph.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")}, {Type: 1, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6801")}}
	if err := testMonitor(t, d).SendBeacon(ctx, Beacon{Available: true, Addresses: advertised, Commands: []cephmaps.MgrCommand{{Command: "c", Module: "mgr", Permissions: "r", Flags: 8}}, Clients: []cephmaps.MgrClient{{Name: "z"}, {Name: "a", Addresses: advertised[:1]}}}); err != nil {
		t.Fatal(err)
	}
	var beacons []cephmaps.MgrBeacon
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		f.Mu.Lock()
		beacons = append([]cephmaps.MgrBeacon(nil), f.Beacons...)
		f.Mu.Unlock()
		if len(beacons) == 2 {
			break
		}
	}
	if len(beacons) != 2 || beacons[0].GlobalID != 4242 || beacons[0].Name != "x" || beacons[0].FSID != f.Fsid || beacons[0].Available || len(beacons[0].ServerAddresses) != 0 || beacons[0].Metadata["k"] != "v" {
		t.Fatal("standby beacon", beacons)
	}
	if !beacons[1].Available || !reflect.DeepEqual(beacons[1].ServerAddresses, slices.Clone(advertised)) || len(beacons[1].Commands) != 1 || beacons[1].Commands[0].Flags != 8 || beacons[1].Clients[0].Name != "a" || beacons[1].Clients[1].Name != "z" {
		t.Fatal("available beacon", beacons[1])
	}
	if got := d.State().Advertised; !reflect.DeepEqual(got, advertised) {
		t.Fatal("advertised addresses", got)
	}
	active := []ceph.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")}, {Type: 1, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6801")}}
	for _, m := range []message.Message{
		daemontest.MgrMap(2, 99, true, active[:1], 4242),
		daemontest.MgrMap(3, 4242, false, nil, 99),
		daemontest.MgrMap(2, 99, true, active[:1], 4242), // older: never a rollback
	} {
		if err := c.Push(m); err != nil {
			t.Fatal(err)
		}
	}
	if e := nextEvent(t, d); e.Role != RoleStandby || e.Map.Epoch != 2 || e.Null || e.MonitorGeneration != 1 {
		t.Fatal("standby event", e)
	}
	if e := nextEvent(t, d); e.Role != RoleActive || e.Map.Epoch != 3 || e.Map.Available {
		t.Fatal("selection event", e)
	}
	if e := nextEvent(t, d); !e.Stale || e.Map.Epoch != 2 {
		t.Fatal("stale", e)
	}
	if state := d.State(); state.StaleMgrMaps != 1 || state.MgrMapEpoch != 3 || state.Role != RoleActive {
		t.Fatal("stale map changed state", state.StaleMgrMaps, state.MgrMapEpoch, state.Role)
	}
	for _, m := range []message.Message{
		daemontest.MgrMap(maps.NullMgrEpoch, 0, false, nil),
		daemontest.MgrMap(4, 4242, true, active),
	} {
		if err := c.Push(m); err != nil {
			t.Fatal(err)
		}
	}
	if e := nextEvent(t, d); !e.Null || e.Role != RoleAbsent || e.Map.Epoch != maps.NullMgrEpoch {
		t.Fatal("null map event", e)
	}
	e := nextEvent(t, d)
	if e.Role != RoleActive || e.Map.Epoch != 4 || !e.Map.Available || !reflect.DeepEqual(e.Map.ActiveAddresses, daemon.DetachedAddresses(active)) {
		t.Fatal("ordinary map after the null map", e)
	}
	state = d.State()
	if state.MgrMapEpoch != 4 || state.StaleMgrMaps != 1 || state.NullMgrMaps != 1 || state.Role != RoleActive {
		t.Fatal("map counters", state.MgrMapEpoch, state.StaleMgrMaps, state.NullMgrMaps, state.Role)
	}
}

func TestMgrDaemonMapBeforeAdmission(t *testing.T) {
	d, err := Dial(context.Background(), mgrOptions(daemontest.NewFakeMon(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	// Reuse the owned session but drive a fresh delivery so we control
	// exactly when the core releases its queued maps.
	h := testMonitor(t, d).monitor
	a := &daemoncore.Admission{Session: h.Session(), Generation: h.Generation(), MaxFrameSize: h.Limit()}
	in := (presenceRole{daemon: d}).MonitorInbound(a, &messenger.Transport{GlobalID: d.Identity().GlobalID})
	m := daemontest.MgrMap(3, d.Identity().GlobalID, false, nil)
	m.Version = 1
	if err := in.Deliver(m); err != nil {
		t.Fatal(err)
	}
	if state := d.State(); state.MgrMapEpoch != 0 || state.Role != RoleAbsent {
		t.Fatal("map published before admission", state.MgrMapEpoch, state.Role)
	}
	d.core.Lock()
	in.Release()
	d.core.Unlock()
	if state := d.State(); state.MgrMapEpoch != 3 || state.Role != RoleActive {
		t.Fatal("map missing after admission", state.MgrMapEpoch, state.Role)
	}
}

func TestMgrDaemonRenewsTicketsInSessionAndRefreshesOnInvalidation(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	f.AuthTTL = 2 * time.Second
	d, err := Dial(context.Background(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	c := f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := d.WaitRotatingKeys(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	// RenewAfter is three quarters of the 2 s validity.
	state := waitDaemon(t, d, func(s State) bool { return s.Renewals > 0 })
	if state.Monitor.Generation != 1 || state.Identity.GlobalID != 4242 {
		t.Fatal("renewal replaced the session or identity", state)
	}
	// A service-key wipe raises the MonMap auth epoch: the held set is
	// discarded and fetched again on the same session.
	if err := c.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(20, f.Fsid, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 2, 1)}); err != nil {
		t.Fatal(err)
	}
	second, err := d.WaitRotatingKeys(ctx, first.Generation)
	if err != nil || second.Invalidations != 1 || second.Keys[0].ID == first.Keys[0].ID || second.MonitorGeneration != 1 {
		t.Fatal("refresh after invalidation", first, second, err)
	}
}

// TestMgrDaemonStaleRotatingReplyCannotRepublish parks a verified rotating
// reply of the first MON session before its publication, replaces the
// session with one whose MonMap raises the auth epoch, lets the new session
// publish, then releases the old reply: the visible set must not change.
func TestMgrDaemonStaleRotatingReplyCannotRepublish(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	parked, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hooks := &daemon.Hooks{BeforeRotatingPublish: func(generation uint64) {
		if generation == 1 {
			once.Do(func() { close(parked); <-release })
		}
	}}
	ctx := daemon.WithHooks(context.Background(), hooks)
	d, err := Dial(ctx, mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	first := f.Next(t)
	select {
	case <-parked:
	case <-time.After(5 * time.Second):
		t.Fatal("first rotating reply never arrived")
	}
	// MON loss while the old reply waits; the next MON also reports a
	// service-key wipe (a higher auth epoch), which invalidates the set.
	f.Mu.Lock()
	f.AuthEpoch = 1
	f.Mu.Unlock()
	_ = first.Conn.Close()
	f.Next(t)
	wait, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	current, err := d.WaitRotatingKeys(wait, 0)
	if err != nil || current.MonitorGeneration != 2 || current.Keys[0].ID != 8 || current.Invalidations != 1 {
		t.Fatal("new session set", current, err)
	}
	close(release)
	state := waitDaemon(t, d, func(s State) bool { return s.StaleRotatingReplies == 1 })
	if !reflect.DeepEqual(state.RotatingKeys, current) {
		t.Fatal("stale reply changed the visible set", state.RotatingKeys, current)
	}
}

func TestMgrDaemonReconnectReclaimsGlobalIDAndFencesAnotherID(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	f.Gids = []uint64{4242, 4242, 5000}
	d, err := Dial(context.Background(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	_ = f.Next(t).Conn.Close()
	second := f.Next(t)
	state := waitDaemon(t, d, func(s State) bool { return s.Monitor.Ready && s.Monitor.Generation == 2 })
	f.Mu.Lock()
	reclaims := append([]uint64(nil), f.Reclaims...)
	f.Mu.Unlock()
	if state.Identity.GlobalID != 4242 || !reflect.DeepEqual(reclaims, []uint64{0, 4242}) {
		t.Fatal("reconnection did not reclaim the global ID", state.Identity, reclaims)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	secondMonitor := testMonitor(t, d)
	if err := secondMonitor.SendBeacon(ctx, Beacon{}); err != nil {
		t.Fatal("beacon after reconnection", err)
	}
	_ = second.Conn.Close()
	state = waitDaemon(t, d, func(s State) bool { return s.Err != nil })
	if !errors.Is(state.Err, presence.ErrIdentityChanged) {
		t.Fatal("a new global ID was not fenced", state.Err)
	}
	if _, err := d.Monitor(ctx); !errors.Is(err, presence.ErrIdentityChanged) {
		t.Fatal("waits do not report the fence", err)
	}
	if err := secondMonitor.SendBeacon(ctx, Beacon{}); !errors.Is(err, presence.ErrIdentityChanged) {
		t.Fatal("beacon under another identity", err)
	}
}

func TestMgrDaemonInboundOverflowEndsTheDaemonAfterDraining(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	options := mgrOptions(f)
	options.MaxFrameSize, options.MaxInboundBytes = 8192, 8192
	d, err := Dial(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	c := f.Next(t)
	h := testMonitor(t, d)
	if err := c.Push(message.Message{Type: 999, Version: 1, CompatVersion: 1, Transaction: 1, Front: make([]byte, 4096)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Push(daemontest.MgrMap(2, 4242, false, nil)); err != nil {
		t.Fatal(err)
	}
	waitDaemon(t, d, func(s State) bool { return errors.Is(s.Err, ErrInboundOverflow) })
	if state := d.State(); state.MgrMapEpoch != 0 {
		t.Fatal("rejected map changed State", state.MgrMapEpoch)
	}
	ctx := daemontest.Bounded(t)
	if e, err := h.Next(ctx); err != nil || e.Transaction != 1 {
		t.Fatal(e, err)
	}
	if _, err := h.Next(ctx); !errors.Is(err, ErrInboundOverflow) || !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
}

// TestMgrDaemonBeaconSurvivesCallerCancellation cancels each beacon's context
// as soon as SendBeacon returns, as a consumer's per-call timeout does. Every
// admitted beacon must still reach the MON.
func TestMgrDaemonBeaconSurvivesCallerCancellation(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(context.Background(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	f.Next(t)
	const beacons = 50
	for i := range beacons {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := testMonitor(t, d).SendBeacon(ctx, Beacon{Metadata: map[string]string{"n": strconv.Itoa(i)}})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		f.Mu.Lock()
		n := len(f.Beacons)
		f.Mu.Unlock()
		if n == beacons {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d admitted beacons reached the MON", n, beacons)
		}
	}
}

// TestMgrDaemonRetiresSessionWithUnansweredAuthRequest withholds the first
// rotating reply on a MON session that otherwise stays live. The request's
// deadline (KeepaliveTimeout) must retire that session, and the next session
// must refresh from an empty request queue.
func TestMgrDaemonRetiresSessionWithUnansweredAuthRequest(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	f.OnRotating = func(_ *daemontest.FakeMonConn, n int) bool { return n > 0 }
	options := mgrOptions(f)
	options.KeepaliveTimeout = 1500 * time.Millisecond
	d, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	first := f.Next(t)
	// Keep the first transport live, so only the request deadline can end it.
	live := make(chan struct{})
	defer close(live)
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-live:
				return
			case <-tick.C:
				if first.Push(daemontest.MgrMap(2, 99, false, nil, 4242)) != nil {
					return
				}
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	keys, err := d.WaitRotatingKeys(ctx, 0)
	if err != nil || keys.MonitorGeneration != 2 || keys.Keys[0].ID != 8 {
		t.Fatal("refresh after the unanswered request", keys, err)
	}
	state := d.State()
	if state.Err != nil || state.Identity.GlobalID != 4242 || state.Monitor.Generation != 2 {
		t.Fatal("deadline ended the daemon or changed its identity", state)
	}
}

// TestMgrDaemonFatalMonMapCausesEndTheDaemon sends a MonMap of another
// cluster, one below Tentacle, or an undecodable MgrMap, on an established
// session and on a reconnecting session's admission. Each must end the
// daemon with that cause, without another MON session.
func TestMgrDaemonFatalMonMapCausesEndTheDaemon(t *testing.T) {
	other := [16]byte{2}
	invalidMgrMap := message.Message{Type: ceph.MgrMapMessage, Front: daemontest.MgrMap(2, 99, false, nil, 4242).Front[:20]}
	for _, test := range []struct {
		name      string
		reconnect bool
		release   uint8
		fsid      [16]byte
		message   *message.Message
		cause     func(error) bool
	}{
		{name: "established FSID", fsid: other, cause: isFSIDMismatch},
		{name: "established release", release: 19, cause: isReleaseRejection},
		{name: "established MgrMap", message: &invalidMgrMap, cause: isTerminalFrame},
		{name: "reconnect FSID", reconnect: true, fsid: other, cause: isFSIDMismatch},
		{name: "reconnect release", reconnect: true, release: 19, cause: isReleaseRejection},
	} {
		run := func(t *testing.T) {
			f := daemontest.NewFakeMon(t)
			release, fsid := test.release, test.fsid
			if release == 0 {
				release = 20
			}
			if fsid == [16]byte{} {
				fsid = f.Fsid
			}
			if test.reconnect {
				f.MonMap = func(index int) (uint8, [16]byte) {
					if index == 0 {
						return 20, f.Fsid
					}
					return release, fsid
				}
			}
			opts := mgrOptions(f)
			dial := opts.DialContext
			var attempts atomic.Int32
			opts.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				attempts.Add(1)
				return dial(ctx, network, addr)
			}
			d, err := Dial(context.Background(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(d)
			c := f.Next(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
				t.Fatal(err)
			}
			switch {
			case test.reconnect:
				_ = c.Conn.Close()
			case test.message != nil:
				if err := c.Push(*test.message); err != nil {
					t.Fatal(err)
				}
			default:
				if err := c.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(release, fsid, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 2, 0)}); err != nil {
					t.Fatal(err)
				}
			}
			state := waitDaemon(t, d, func(s State) bool { return s.Err != nil })
			if !test.cause(state.Err) {
				t.Fatal("terminal cause", state.Err)
			}
			if _, err := d.Monitor(ctx); !test.cause(err) {
				t.Fatal("waits do not report the cause", err)
			}
			// Let a retry run before Close can cancel it.
			<-time.After(2 * time.Second)
			synctest.Wait()
			sessions := int(attempts.Load())
			want := 1
			if test.reconnect {
				want = 2
			}
			if sessions != want {
				t.Fatalf("%d MON dial attempts, want %d", sessions, want)
			}
		}
		t.Run(test.name, func(t *testing.T) { synctest.Test(t, run) })
	}
}

func isFSIDMismatch(err error) bool {
	var terminal *presence.TerminalError
	return errors.As(err, &terminal) && strings.Contains(err.Error(), "FSID mismatch")
}

func isReleaseRejection(err error) bool { return errors.Is(err, ceph.ErrRelease) }

func isTerminalFrame(err error) bool {
	var terminal *presence.TerminalError
	return errors.As(err, &terminal) && errors.Is(err, message.ErrFrame)
}

// TestMgrDaemonSettlesFatalCauseBeforeCloseCallback ends the established MON
// session with a MonMap of another cluster and holds that session's close
// callback, so its Done is observable while sessionClosed has not run. The
// supervisor must classify the session's own error and end the daemon with
// it instead of reconnecting as after MON loss.
func TestMgrDaemonSettlesFatalCauseBeforeCloseCallback(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hooks := &daemon.Hooks{BeforeSessionClosed: func(generation uint64) {
		if generation == 1 {
			once.Do(func() { close(entered); <-release })
		}
	}}
	d, err := Dial(daemon.WithHooks(context.Background(), hooks), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	defer close(release) // before Close, which waits for the held callback
	first := f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := first.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(20, [16]byte{2}, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 2, 0)}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the close callback never ran")
	}
	result := make(chan error, 1)
	go func() {
		_, err := d.Monitor(ctx)
		result <- err
	}()
	select {
	case <-f.Ready:
		t.Fatal("the supervisor reconnected before the fatal cause was settled")
	case err := <-result:
		if !isFSIDMismatch(err) {
			t.Fatal("terminal cause", err)
		}
	}
	if state := d.State(); !isFSIDMismatch(state.Err) || state.Monitor.Generation != 1 {
		t.Fatal("daemon state", state)
	}
}

// TestMgrDaemonEndedSessionCannotPublish parks a verified rotating reply,
// ends its session with transport loss and keeps the reconnection dialing,
// so d.mon still names the ended session when the reply resumes. The reply
// must count as stale instead of publishing a set of the ended session.
func TestMgrDaemonEndedSessionCannotPublish(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	parked, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hooks := &daemon.Hooks{BeforeRotatingPublish: func(generation uint64) {
		once.Do(func() { close(parked); <-resume })
	}}
	options := mgrOptions(f)
	dial := options.DialContext
	var dials atomic.Int32
	redial, hold := make(chan struct{}), make(chan struct{})
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if dials.Add(1) > 1 {
			select {
			case <-redial:
			default:
				close(redial)
			}
			select {
			case <-hold:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return dial(ctx, network, endpoint)
	}
	d, err := Dial(daemon.WithHooks(context.Background(), hooks), options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	defer close(hold)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-parked:
	case <-ctx.Done():
		t.Fatal("first rotating reply never arrived")
	}
	d.core.Lock()
	s, _ := d.core.MonitorLocked()
	d.core.Unlock()
	s.Fail(errors.New("test transport loss"))
	select {
	case <-redial:
	case <-ctx.Done():
		t.Fatal("no reconnection")
	}
	close(resume)
	state := waitDaemon(t, d, func(s State) bool { return s.StaleRotatingReplies == 1 })
	if state.RotatingKeys.Generation != 0 || state.Err != nil {
		t.Fatal("an ended session published its rotating set", state.RotatingKeys, state.Err)
	}
}

func TestMgrReconnectRestoresUnreadMap(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(t.Context(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	first := f.Next(t)
	if err := first.Push(daemontest.MgrMap(2, 4242, false, nil)); err != nil {
		t.Fatal(err)
	}
	waitDaemon(t, d, func(s State) bool { return s.MgrMapEpoch == 2 })
	_ = first.Conn.Close()
	second := f.Next(t)
	waitDaemon(t, d, func(s State) bool { return s.Monitor.Generation == 2 && s.Monitor.Ready })
	m := testMonitor(t, d)
	for _, epoch := range []uint32{2, 2, 3} {
		if err := second.Push(daemontest.MgrMap(epoch, 4242, false, nil)); err != nil {
			t.Fatal(err)
		}
	}
	for i, epoch := range []uint32{2, 2, 3} {
		msg, err := m.Next(daemontest.Bounded(t))
		e := msg.MgrMap
		if err != nil || e == nil || e.Map.Epoch != epoch || e.Stale != (i == 1) || e.MonitorGeneration != 2 || e.Role != RoleActive {
			t.Fatal("replacement map", e, err)
		}
	}
}

func TestDaemonMinimumRelease(t *testing.T) {
	for _, major := range []byte{19, 20, 21} {
		t.Run(fmt.Sprint(major), func(t *testing.T) {
			f := daemontest.NewFakeMon(t)
			f.SetRelease(major)
			d, err := Dial(daemontest.Bounded(t), mgrOptions(f))
			if d != nil {
				defer func() { _ = d.Close() }()
			}
			if major < 20 {
				if !errors.Is(err, ceph.ErrRelease) || d != nil {
					t.Fatal("unsupported MON minimum", err)
				}
				return
			}
			if err != nil || d.Identity().GlobalID != f.Gids[0] {
				t.Fatal("daemon admission", err)
			}
		})
	}
}

func TestLegacyManagerKeepsDaemonMonitor(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	ctx := daemontest.Bounded(t)
	d, err := Dial(ctx, mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	c := f.Next(t)
	legacy := []ceph.Address{{Type: ceph.AddressLegacy, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")}}
	if err := c.Push(daemontest.MgrMap(2, 99, true, legacy, 4242)); err != nil {
		t.Fatal(err)
	}
	e := nextEvent(t, d)
	if !e.Map.Available || !slices.Equal(e.Map.ActiveAddresses, legacy) || e.Role != RoleStandby {
		t.Fatal(e)
	}
	if _, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: e.Map.ActiveGlobalID, Addresses: e.Map.ActiveAddresses}); !errors.Is(err, cephmgr.ErrNoMsgr2Address) {
		t.Fatal(err)
	}
	if err := c.Push(daemontest.MgrMap(3, 99, false, nil)); err != nil {
		t.Fatal(err)
	}
	if got := nextEvent(t, d); got.MonitorGeneration != e.MonitorGeneration || got.Map.Epoch != 3 {
		t.Fatal(got)
	}
}

func TestDaemonMonitorRefusalRecovery(t *testing.T) {
	const first, second = "192.0.2.1:3300", "192.0.2.2:3300"
	for _, scenario := range []string{"fallback", "all refused", "mixed then success", "rotating refusal"} {
		t.Run(scenario, func(t *testing.T) {
			f := daemontest.NewFakeMon(t)
			ctx := daemontest.Bounded(t)
			opts := mgrOptions(f)
			opts.Monitors = []string{first, second}
			dial := opts.DialContext
			var calls atomic.Int32
			refused := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -13}
			opts.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				n := calls.Add(1)
				if scenario == "fallback" {
					if endpoint == first {
						return nil, refused
					}
					return dial(ctx, network, endpoint)
				}
				if n > 1 {
					if n == 2 && endpoint != second {
						t.Errorf("first reconnect used %s", endpoint)
					}
					if scenario == "all refused" {
						return nil, refused
					}
					if scenario == "mixed then success" {
						if n == 2 {
							return nil, refused
						}
						if n == 3 {
							return nil, context.DeadlineExceeded
						}
					}
				}
				return dial(ctx, network, endpoint)
			}
			if scenario == "rotating refusal" {
				f.OnRotating = func(c *daemontest.FakeMonConn, n int) bool {
					if n != 0 {
						return true
					}
					if err := c.Push(daemontest.AuthReplyMessage(4242, refused.Code, nil)); err != nil {
						t.Error(err)
					}
					return false
				}
			}
			d, err := Dial(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(d)
			firstConn := f.Next(t)
			if scenario == "fallback" {
				if calls.Load() != 2 || !d.State().Monitor.Ready {
					t.Fatal("did not admit second MON")
				}
				return
			}
			if scenario != "rotating refusal" {
				_ = firstConn.Conn.Close()
			}
			s := waitDaemon(t, d, func(s State) bool { return s.Err != nil || s.Monitor.Ready && s.Monitor.Generation > 1 })
			if scenario == "all refused" {
				if !errors.Is(s.Err, refused) || calls.Load() != 3 {
					t.Fatal("expected refusal by both MONs", s.Err, calls.Load())
				}
				return
			}
			if s.Err != nil || s.Identity.GlobalID != 4242 {
				t.Fatal(s)
			}
			if scenario == "rotating refusal" {
				if keys, err := d.WaitRotatingKeys(ctx, 0); err != nil || keys.MonitorGeneration != s.Monitor.Generation {
					t.Fatal(keys, err)
				}
			}
			if err := testMonitor(t, d).SendBeacon(ctx, Beacon{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
