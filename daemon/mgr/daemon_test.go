package mgr

import (
	"context"
	"errors"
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

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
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
	event, err := testMonitor(t, d).NextMgrMap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return event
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
	hello := append([]uint8(nil), f.Hello...)
	f.Mu.Unlock()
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
		daemontest.MgrMap(maps.NullMgrEpoch, 0, false, nil),
		daemontest.MgrMap(4, 4242, true, active),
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

func TestMgrDaemonMapOverflowFailsClosedAfterDraining(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	options := mgrOptions(f)
	options.MaxBufferedMaps = 2
	d, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	c := f.Next(t)
	bound := testMonitor(t, d)
	for epoch := uint32(2); epoch <= 4; epoch++ {
		if err := c.Push(daemontest.MgrMap(epoch, 99, false, nil, 4242)); err != nil {
			break
		}
	}
	waitDaemon(t, d, func(s State) bool { return s.Err != nil })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, epoch := range []uint32{2, 3} {
		if e, err := bound.NextMgrMap(ctx); err != nil || e.Map.Epoch != epoch {
			t.Fatal("accepted map lost", epoch, e, err)
		}
	}
	if _, err := bound.NextMgrMap(ctx); !errors.Is(err, ErrMapOverflow) || errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal("overflow", err)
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

// idleCore is a daemon core that never connects, for the MGR role's
// waits on state guarded by its lock.
func idleCore(t *testing.T) *daemoncore.Daemon {
	t.Helper()
	d, err := daemoncore.New(context.Background(), daemoncore.Options{}, &cephx.Client{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// TestMgrDaemonCanceledWaitConsumesNothing calls NextMgrMap and NextDigest
// with a canceled context while an event and a digest are queued.
func TestMgrDaemonCanceledWaitConsumesNothing(t *testing.T) {
	d := &MonitorSession{daemon: &Daemon{core: idleCore(t), subscribeDigest: true}, inbox: &monSession{}}
	d.inbox.events = []MapEvent{{Null: true}}
	d.inbox.digest = &control.ClusterDigest{MonStatus: []byte("{}")}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.NextMgrMap(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("NextMgrMap", err)
	}
	if _, err := d.NextDigest(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("NextDigest", err)
	}
	if len(d.inbox.events) != 1 || d.inbox.digest == nil {
		t.Fatal("a canceled wait consumed a queued value", d.inbox.events, d.inbox.digest)
	}
	if event, err := d.NextMgrMap(context.Background()); err != nil || !event.Null {
		t.Fatal("queued event", event, err)
	}
	if digest, err := d.NextDigest(context.Background()); err != nil || string(digest.MonStatus) != "{}" {
		t.Fatal("queued digest", digest, err)
	}
}

// TestMgrDaemonCanceledContendedWaitConsumesNothing cancels NextMgrMap and
// NextDigest after they sampled a live context but before they acquired
// daemon.mu, and publishes an event and a digest under that lock. Neither
// value existed before cancellation, so each call must return the context
// error and leave the value queued.
func TestMgrDaemonCanceledContendedWaitConsumesNothing(t *testing.T) {
	d := &MonitorSession{daemon: &Daemon{core: idleCore(t), subscribeDigest: true}, inbox: &monSession{}}
	err := clienttest.ContendedCancel(t, d.daemon.core, func(ctx context.Context) error {
		_, err := d.NextMgrMap(ctx)
		return err
	}, func() {
		d.inbox.events = append(d.inbox.events, MapEvent{Null: true})
		d.daemon.core.SignalLocked()
	})
	if !errors.Is(err, context.Canceled) || len(d.inbox.events) != 1 {
		t.Fatal("NextMgrMap consumed an event published after cancellation", err, d.inbox.events)
	}
	err = clienttest.ContendedCancel(t, d.daemon.core, func(ctx context.Context) error {
		_, err := d.NextDigest(ctx)
		return err
	}, func() {
		d.inbox.digest = &control.ClusterDigest{MonStatus: []byte("{}")}
		d.daemon.core.SignalLocked()
	})
	if !errors.Is(err, context.Canceled) || d.inbox.digest == nil {
		t.Fatal("NextDigest consumed a digest published after cancellation", err, d.inbox.digest)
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
	for _, epoch := range []uint32{2, 3} {
		e, err := m.NextMgrMap(daemontest.Bounded(t))
		if err != nil || e.Map.Epoch != epoch || e.MonitorGeneration != 2 || e.Role != RoleActive {
			t.Fatal("replacement map", e, err)
		}
	}
}
