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
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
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
