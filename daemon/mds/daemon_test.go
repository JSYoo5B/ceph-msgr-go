package mds

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The MDS daemon role against synthetic peers. They share the Go frame
// codec and CephX implementation, so these tests check identity, routing,
// ordering and refusals; the native vectors in internal/proto/mds and
// internal/proto/mgr and the native integration test cover wire compatibility.

var testMDSAddresses = []ceph.Address{{Type: 2, Nonce: 9, Endpoint: netip.MustParseAddrPort("192.0.2.7:6800")}}

// newFakeMDSMon is a fake MON that admits mds.a as global ID 50, the GID
// of the first daemon of the native populated MDSMap vector.
func newFakeMDSMon(t *testing.T) *daemontest.FakeMon {
	f := daemontest.NewFakeMon(t)
	f.Entity, f.Name, f.Services, f.ServerFeatures = ceph.EntityTypeMDS, "a", cephx.MDSDaemonServices, policy.MDSMonFeatures
	f.Gids = []uint64{50}
	return f
}

func mdsTestOptions(f *daemontest.FakeMon) Options {
	o := f.Options()
	return Options{Monitors: o.Monitors, Identity: "mds.a", Key: o.Key, Addresses: testMDSAddresses,
		ConnectTimeout: o.ConnectTimeout, KeepaliveInterval: o.KeepaliveInterval, KeepaliveTimeout: o.KeepaliveTimeout, DialContext: o.DialContext}
}

func dialTestMDS(t *testing.T, f *daemontest.FakeMon, edit func(*Options)) *Daemon {
	t.Helper()
	options := mdsTestOptions(f)
	if edit != nil {
		edit(&options)
	}
	d, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d
}

// testMDSMap is the native populated MMDSMap vector with the fake MON's
// FSID and epoch.
func testMDSMap(t *testing.T, epoch uint32) message.Message {
	t.Helper()
	raw, err := os.ReadFile("../../internal/proto/mds/testdata/mds-map-native-mdsmap-populated.front.hex")
	if err != nil {
		t.Fatal(err)
	}
	front, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	copy(front[:16], []byte{1})
	clear(front[1:16])
	binary.LittleEndian.PutUint32(front[16:20], epoch)
	binary.LittleEndian.PutUint32(front[30:34], epoch)
	return message.Message{Type: ceph.MDSMapMessage, Version: 2, CompatVersion: 1, Front: front}
}

func testMDSBeacon(gid uint64, state int32) cephmds.Beacon {
	b := cephmds.Beacon{LastEpochSeen: 3, FSID: [16]byte{1}, GlobalID: gid, State: state, Seq: 4, Name: "a",
		Compat: cephmds.CompatSet{
			Compatible:         cephmds.FeatureSet{Names: []cephmds.NamedFeature{}},
			ReadOnlyCompatible: cephmds.FeatureSet{Names: []cephmds.NamedFeature{}},
			Incompatible:       cephmds.FeatureSet{Mask: 2, Names: []cephmds.NamedFeature{{ID: 1, Name: "base v0.20"}}},
		},
		MDSFeatures: 0x3fff,
	}
	if state == cephmds.StateBoot {
		b.SysInfo = map[string]string{"hostname": "h"}
	}
	return b
}

func testMonCommandReply(transaction uint64, result int32, status string, output []byte) message.Message {
	e := wire.Encoder{}
	e.U64(0)
	e.U16(0xffff)
	e.U64(0)
	e.U32(uint32(result))
	e.String(status)
	e.U32(0)
	return message.Message{Type: ceph.MonCommandReplyMessage, Version: 1, CompatVersion: 1, Transaction: transaction, Front: e.Data, Data: output}
}

func nextMDS(t *testing.T, next func(context.Context) (ControlMessage, error)) ControlMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m, err := next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// receivedOf polls the fake peer until it holds n messages of type typ.
func receivedOf(t *testing.T, mu *sync.Mutex, all *[]message.Message, typ uint16, n int) []message.Message {
	t.Helper()
	var got []message.Message
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		got = got[:0]
		mu.Lock()
		for _, m := range *all {
			if m.Type == typ {
				got = append(got, m)
			}
		}
		mu.Unlock()
		if len(got) >= n {
			return got
		}
	}
	t.Fatalf("%d messages of type %#x, want %d", len(got), typ, n)
	return nil
}

func TestMDSDaemonPresentsTheMDSIdentityOnItsMonSession(t *testing.T) {
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, nil)
	f.Next(t)
	if id := d.Identity(); id != (Identity{Entity: "mds.a", Name: "a", GlobalID: 50, FSID: ceph.FSID{0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}}) {
		t.Fatal("identity", id)
	}
	f.Mu.Lock()
	hello, idents := append([]uint8(nil), f.Hello...), append([]daemontest.ClientIdent(nil), f.Idents...)
	f.Mu.Unlock()
	if !reflect.DeepEqual(hello, []uint8{uint8(ceph.EntityTypeMDS)}) {
		t.Fatal("HELLO entity type", hello)
	}
	want := daemontest.ClientIdent{Addresses: slices.Clone(testMDSAddresses), Name: RankNone, Supported: policy.MDSMonFeatures, Required: policy.MDSMonRequiredFeatures}
	if len(idents) != 1 || !reflect.DeepEqual(idents[0], want) {
		t.Fatalf("CLIENT_IDENT %+v, want %+v", idents, want)
	}
	state := d.State()
	var services []string
	for _, ticket := range state.Tickets {
		services = append(services, ticket.Service)
	}
	if !reflect.DeepEqual(services, []string{"auth", "mon", "osd", "mds", "mgr"}) {
		t.Fatal("native MDS ticket set", services)
	}
	if state.MessengerName != RankNone || state.Monitor.Features != policy.MDSMonFeatures || !state.Monitor.Ready {
		t.Fatalf("state %+v", state)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if keys, err := d.WaitRotatingKeys(ctx, 0); err != nil || len(keys.Keys) != 3 {
		t.Fatal("rotating MDS secrets", keys, err)
	}
	// The daemon itself subscribes to the MonMap alone.
	subscribe := receivedOf(t, &f.Mu, &f.Received, ceph.SubscribeMessage, 1)[0]
	if want, _ := mon.SubscribeItems([]cephmon.SubscribeItem{{What: "monmap"}}, "", 0); string(subscribe.Front) != string(want.Front) {
		t.Fatalf("daemon subscription %x, want %x", subscribe.Front, want.Front)
	}
}

func TestMDSMonitorCommandFrameLimit(t *testing.T) {
	f := newFakeMDSMon(t)
	const limit = 4096
	d := dialTestMDS(t, f, func(o *Options) { o.MaxFrameSize = limit })
	ctx := daemontest.Bounded(t)
	h, err := d.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Each word fits alone. First exceed the limit with raw bytes,
	// then only when the frame header and command fields are included.
	for _, size := range []int{limit, limit - message.HeaderSize} {
		if err := h.SendCommand(ctx, 12, []string{"status"}, make([]byte, size)); !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, cephmds.ErrDaemonControlContent) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(size, err)
		}
	}
	if err := h.SendCommand(ctx, 13, []string{"status"}, nil); err != nil {
		t.Fatal(err)
	}
	if got := receivedOf(t, &f.Mu, &f.Received, ceph.MonCommandMessage, 1)[0]; got.Transaction != 13 {
		t.Fatal("refused request reached the MON", got.Transaction)
	}
}

func TestMDSDaemonSendsControlAndDeliversInboundInOrder(t *testing.T) {
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, nil)
	c := f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := d.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if h.Generation() != 1 || h.Features() != policy.MDSMonFeatures {
		t.Fatal("handle", h.Generation(), h.Features())
	}

	// A beacon naming another GID is refused before anything is sent.
	if err := h.SendBeacon(ctx, testMDSBeacon(51, cephmds.StateBoot)); !errors.Is(err, ErrBeaconIdentity) {
		t.Fatal("foreign GID beacon", err)
	}
	if err := h.SendBeacon(ctx, cephmds.Beacon{GlobalID: 50, State: cephmds.StateStandby, SysInfo: map[string]string{"a": "b"}}); !errors.Is(err, cephmds.ErrDaemonControlContent) {
		t.Fatal("sys_info outside boot", err)
	}
	boot := testMDSBeacon(50, cephmds.StateBoot)
	if err := h.SendBeacon(ctx, boot); err != nil {
		t.Fatal(err)
	}
	if err := h.Subscribe(ctx, []cephmon.SubscribeItem{{What: "mdsmap"}, {What: "mgrmap"}, {What: "osdmap", Start: 7, Flags: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := h.SendLoadTargets(ctx, cephmds.LoadTargets{GlobalID: 50, Targets: []int32{1, 3}}); err != nil {
		t.Fatal(err)
	}
	if err := h.SendRemoveSnaps(ctx, cephmds.RemoveSnaps{Snaps: map[int32][]uint64{2: {5, 4}}}); err != nil {
		t.Fatal(err)
	}
	if err := h.SendCommand(ctx, 9, []string{`{"prefix":"osd blocklist"}`}, []byte("in")); err != nil {
		t.Fatal(err)
	}
	if err := h.SendCommand(ctx, 9, nil, nil); !errors.Is(err, cephmds.ErrDaemonControlContent) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("empty command sent")
	}
	beacons := receivedOf(t, &f.Mu, &f.Received, ceph.MDSBeaconMessage, 1)
	if len(beacons) != 1 {
		t.Fatal("refused beacons reached the MON", len(beacons))
	}
	if got, err := mdsproto.DecodeBeacon(beacons[0], 0); err != nil || !reflect.DeepEqual(got, boot) {
		t.Fatalf("beacon %#v, want %#v: %v", got, boot, err)
	}
	subscriptions := receivedOf(t, &f.Mu, &f.Received, ceph.SubscribeMessage, 2)
	if want, _ := mon.SubscribeItems([]cephmon.SubscribeItem{{What: "mdsmap"}, {What: "mgrmap"}, {What: "osdmap", Start: 7, Flags: 1}}, "", 0); string(subscriptions[1].Front) != string(want.Front) {
		t.Fatal("consumer subscription")
	}
	targets := receivedOf(t, &f.Mu, &f.Received, ceph.MDSLoadTargetsMessage, 1)[0]
	if want, _ := mdsproto.EncodeLoadTargets(cephmds.LoadTargets{GlobalID: 50, Targets: []int32{1, 3}}, 0); string(targets.Front) != string(want.Front) {
		t.Fatal("load targets")
	}
	snaps := receivedOf(t, &f.Mu, &f.Received, ceph.RemoveSnapsMessage, 1)[0]
	if got, _, err := mdsproto.DecodeRemoveSnaps(snaps, 0); err != nil || !reflect.DeepEqual(got.Snaps, map[int32][]uint64{2: {5, 4}}) {
		t.Fatal("remove snaps", got, err)
	}
	command := receivedOf(t, &f.Mu, &f.Received, ceph.MonCommandMessage, 1)[0]
	if command.Transaction != 9 || string(command.Data) != "in" || !strings.Contains(string(command.Front), "osd blocklist") {
		t.Fatalf("command %+v", command)
	}

	if err := h.QueryMapVersion(ctx, 10, "fsmap"); err != nil {
		t.Fatal(err)
	}
	q := receivedOf(t, &f.Mu, &f.Received, ceph.MonGetVersionMessage, 1)[0]
	if got, err := mon.DecodeMonGetVersion(q, 0); err != nil || q.Transaction != 10 || got.Handle != 10 || got.What != "fsmap" {
		t.Fatal(q, got, err)
	}
	vr, err := mon.EncodeMonGetVersionReply(10, 45, 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	vr.Transaction = 10
	logAck, err := mon.EncodeLogAck(cephmon.LogAck{Last: 2, HasChannel: true}, 0)
	if err != nil {
		t.Fatal(err)
	}
	config, err := mon.EncodeMonConfig(map[string]string{}, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Inbound: every type in arrival order, decoded where the role decodes.
	reply := testMDSBeacon(50, cephmds.StateStandby)
	reply.Compat = cephmds.CompatSet{Compatible: cephmds.FeatureSet{Names: []cephmds.NamedFeature{}}, ReadOnlyCompatible: cephmds.FeatureSet{Names: []cephmds.NamedFeature{}}, Incompatible: cephmds.FeatureSet{Names: []cephmds.NamedFeature{}}}
	replyMessage, err := mdsproto.EncodeBeacon(reply, 0)
	if err != nil {
		t.Fatal(err)
	}
	snapReply, _ := mdsproto.EncodeRemoveSnaps(cephmds.RemoveSnaps{Snaps: map[int32][]uint64{2: {5, 4}}}, 0)
	null := testMDSMap(t, math.MaxUint32)
	osdMap := message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 1, Front: []byte{1, 2, 3}, Middle: []byte{4}, Data: []byte{5}}
	for _, m := range []message.Message{testMDSMap(t, 23), replyMessage, snapReply, testMonCommandReply(9, -13, "denied", []byte("out")), vr, daemontest.MgrMap(4, 99, true, []ceph.Address{{Type: 2, Nonce: 1, Endpoint: netip.MustParseAddrPort("192.0.2.5:6800")}}), osdMap, logAck, config, null} {
		if err := c.Push(m); err != nil {
			t.Fatal(err, h.monitor.Session().Err())
		}
	}
	m := nextMDS(t, h.Next)
	if m.Peer != uint8(ceph.EntityTypeMon) || m.Generation != 1 || m.MDSMap == nil || m.MDSMap.NullEpoch || m.MDSMap.Update.Epoch != 23 || m.MDSMap.Update.FilesystemID != -1 {
		t.Fatalf("MDSMap %+v", m)
	}
	if self := m.MDSMap.Self; self == nil || self.GID != 50 || self.Name == "" {
		t.Fatalf("own entry %+v", m.MDSMap.Self)
	}
	if len(m.MDSMap.Update.Map.Daemons) != 2 {
		t.Fatal("map entries", m.MDSMap.Update.Map.Daemons)
	}
	if m = nextMDS(t, h.Next); m.BeaconReply == nil || !reflect.DeepEqual(*m.BeaconReply, reply) {
		t.Fatalf("beacon reply %+v", m)
	}
	if m = nextMDS(t, h.Next); m.RemoveSnaps == nil || !reflect.DeepEqual(m.RemoveSnaps.Snaps, map[int32][]uint64{2: {5, 4}}) {
		t.Fatalf("remove snaps reply %+v", m)
	}
	if m = nextMDS(t, h.Next); m.CommandReply == nil || *m.CommandReply != (cephmon.MonCommandReply{Result: -13, Status: "denied"}) || m.Transaction != 9 || string(m.Data) != "out" {
		t.Fatalf("command reply %+v", m)
	}
	if m = nextMDS(t, h.Next); m.Transaction != 10 || m.MapVersion == nil || *m.MapVersion != (cephmon.MapVersion{Newest: 45, Oldest: 7}) {
		t.Fatal("version", m)
	}
	if m = nextMDS(t, h.Next); m.MgrMap == nil || m.MgrMap.Epoch != 4 || m.MgrMap.ActiveGlobalID != 99 {
		t.Fatalf("MgrMap %+v", m)
	}
	m = nextMDS(t, h.Next)
	if m.Type != ceph.OSDMapMessage || m.Version != 4 || string(m.Front) != "\x01\x02\x03" || string(m.Middle) != "\x04" || string(m.Data) != "\x05" ||
		m.MDSMap != nil || m.BeaconReply != nil || m.MgrMap != nil {
		t.Fatalf("raw OSDMap %+v", m)
	}
	if m = nextMDS(t, h.Next); m.LogAck == nil || m.LogAck.Last != 2 {
		t.Fatal(m)
	}
	if m = nextMDS(t, h.Next); m.Config == nil || len(m.Config) != 0 {
		t.Fatal(m)
	}
	if m = nextMDS(t, h.Next); m.MDSMap == nil || !m.MDSMap.NullEpoch {
		t.Fatalf("null map %+v", m)
	}

	// A decoded type that does not decode ends the session with its cause;
	// what was queued before it still drains, then the handle expires.
	if err := c.Push(message.Message{Type: ceph.MDSBeaconMessage, Version: 8, CompatVersion: 6, Front: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("malformed beacon reply did not end the session")
	}
	if _, err := h.Next(ctx); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("expired handle", err)
	}
	if err := h.SendBeacon(ctx, testMDSBeacon(50, cephmds.StateStandby)); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send through an expired handle", err)
	}
	// The daemon reconnects; the new session needs a new handle.
	f.Next(t)
	h2, err := d.Monitor(ctx)
	if err != nil || h2.Generation() != 2 {
		t.Fatal("replacement session", h2, err)
	}
	if d.Identity().GlobalID != 50 {
		t.Fatal("global ID changed")
	}
}

func TestMDSDaemonMessengerNameAppliesToLaterSessions(t *testing.T) {
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, nil)
	c := f.Next(t)
	for _, refused := range []uint64{math.MaxInt32 + 1, 1 << 40} {
		if err := d.SetMessengerName(refused); err == nil || !strings.Contains(err.Error(), "neither RankNone, a rank nor the daemon") {
			t.Fatal("messenger name accepted", refused)
		}
	}
	for _, name := range []uint64{50, RankNone, 0} {
		if err := d.SetMessengerName(name); err != nil || d.MessengerName() != name {
			t.Fatal("messenger name", name, err)
		}
	}
	_ = c.Conn.Close()
	f.Next(t)
	f.Mu.Lock()
	idents := append([]daemontest.ClientIdent(nil), f.Idents...)
	f.Mu.Unlock()
	if len(idents) != 2 || idents[0].Name != RankNone || idents[1].Name != 0 {
		t.Fatalf("CLIENT_IDENT names %+v", idents)
	}
}

func TestMDSDaemonInboundOverflowEndsTheDaemon(t *testing.T) {
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, func(o *Options) { o.MaxFrameSize, o.MaxInboundBytes = 4096, 4096 })
	c := f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := d.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if c.Push(message.Message{Type: ceph.OSDMapMessage, Front: make([]byte, 1000)}) != nil {
			break
		}
	}
	for deadline := time.Now().Add(5 * time.Second); d.State().Err == nil && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
	}
	if err := d.State().Err; !errors.Is(err, ErrInboundOverflow) {
		t.Fatal("overflow did not end the daemon", err)
	}
	if _, err := d.Monitor(ctx); !errors.Is(err, ErrInboundOverflow) {
		t.Fatal("monitor after overflow", err)
	}
	// What was queued before the overflow still drains, then the handle
	// expires.
	if m := nextMDS(t, h.Next); m.Type != ceph.OSDMapMessage {
		t.Fatal("queued message", m.Type)
	}
	for {
		if _, err := h.Next(ctx); err != nil {
			if !errors.Is(err, ErrMonitorExpired) {
				t.Fatal("drained handle", err)
			}
			break
		}
	}
}

func TestMDSDaemonValidatesItsOptions(t *testing.T) {
	f := newFakeMDSMon(t)
	const (
		endpoint = "an MDS address needs type 2, a specific IP and a nonzero port"
		identity = "identity must be mds.<name>"
		inbound  = "MaxInboundBytes must be between MaxFrameSize and 1 GiB"
		inFlight = "MaxInFlight must be between 1 and 1024"
	)
	address := func(kind uint32, addr string) func(*Options) {
		return func(o *Options) { o.Addresses = []ceph.Address{{Type: kind, Endpoint: netip.MustParseAddrPort(addr)}} }
	}
	for _, tc := range []struct {
		name string
		edit func(*Options)
		want string
	}{
		{"no addresses", func(o *Options) { o.Addresses = nil }, "address vector needs 1 to 16 addresses"},
		{"legacy address", address(1, "192.0.2.7:6800"), endpoint},
		{"unspecified IP", address(2, "0.0.0.0:6800"), endpoint},
		{"no port", address(2, "192.0.2.7:0"), endpoint},
		{"MGR identity", func(o *Options) { o.Identity = "mgr.a" }, identity},
		{"numeric name", func(o *Options) { o.Identity = "mds.0" }, identity},
		{"inbound below", func(o *Options) { o.MaxFrameSize, o.MaxInboundBytes = 8192, 4096 }, inbound},
		{"inbound above 1GiB", func(o *Options) { o.MaxInboundBytes = 1<<30 + 1 }, inbound},
		{"in-flight negative", func(o *Options) { o.MaxInFlight = -1 }, inFlight},
		{"in-flight above", func(o *Options) { o.MaxInFlight = 1025 }, inFlight},
	} {
		options := mdsTestOptions(f)
		tc.edit(&options)
		d, err := Dial(daemontest.Bounded(t), options)
		if d != nil {
			_ = d.Close()
		}
		if d != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want %s", tc.name, err, tc.want)
		}
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if len(f.Conns) != 0 {
		t.Fatal("refused options dialed a MON", len(f.Conns))
	}
}

// TestMDSDaemonDeliversNativeNullAndStandbyMaps hands the native null
// MDSMap and the native null map holding only a standby's own entry
// (internal/proto/mds testdata/mds-role-native-provenance.json, which
// internal/proto/mds checks against its producers) to the MON session's
// delivery: the first is marked NullEpoch without an own entry, the second
// carries the daemon's standby entry and no NullEpoch, and another GID's
// daemon finds no entry in it.
func TestMDSDaemonDeliversNativeNullAndStandbyMaps(t *testing.T) {
	var proof struct {
		Fixtures map[string]struct {
			Header string `json:"header_hex"`
			Front  string `json:"front_hex"`
		} `json:"fixtures"`
	}
	raw, err := os.ReadFile("../../internal/proto/mds/testdata/mds-role-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	native := func(name string) message.Message {
		header, err1 := hex.DecodeString(proof.Fixtures[name].Header)
		front, err2 := hex.DecodeString(proof.Fixtures[name].Front)
		m, err := transport.DecodeMessage(transport.Frame{Tag: transport.Message, Segments: [][]byte{header, front, nil, nil}})
		if err1 != nil || err2 != nil || err != nil {
			t.Fatal("native vector", name, err1, err2, err)
		}
		return m
	}
	null, err := decodeMDSControl(native("mdsmap-null"), uint8(ceph.EntityTypeMon), 3, 4242, 1<<20)
	if err != nil || null.MDSMap == nil || !null.MDSMap.NullEpoch || null.MDSMap.Self != nil || null.MDSMap.Update.Epoch != math.MaxUint32 || null.Generation != 3 {
		t.Fatalf("native null map delivered as %+v %v", null.MDSMap, err)
	}
	standby, err := decodeMDSControl(native("mdsmap-standby"), uint8(ceph.EntityTypeMon), 3, 4242, 1<<20)
	if err != nil || standby.MDSMap == nil || standby.MDSMap.NullEpoch || standby.MDSMap.Update.Epoch != 12 {
		t.Fatalf("native standby map delivered as %+v %v", standby.MDSMap, err)
	}
	if self := standby.MDSMap.Self; self == nil || self.GID != 4242 || self.Name != "go-a0" || self.Rank != -1 || self.State != cephmds.StateStandby || self.StateSequence != 3 {
		t.Fatalf("own standby entry %+v", standby.MDSMap.Self)
	}
	other, err := decodeMDSControl(native("mdsmap-standby"), uint8(ceph.EntityTypeMon), 3, 4243, 1<<20)
	if err != nil || other.MDSMap == nil || other.MDSMap.Self != nil {
		t.Fatalf("another GID found an entry: %+v %v", other.MDSMap, err)
	}
}

func TestMonitorStateDuringReplacement(t *testing.T) {
	f := newFakeMDSMon(t)
	d := dialTestMDS(t, f, nil)
	daemontest.CheckMonitorReplacement(t, f, func() (uint64, uint64, bool) {
		m := d.State().Monitor
		return m.Generation, m.Features, m.Ready
	})
}

func TestDaemonMinimumRelease(t *testing.T) {
	for _, major := range []byte{19, 20, 21} {
		t.Run(fmt.Sprint(major), func(t *testing.T) {
			f := newFakeMDSMon(t)
			f.SetRelease(major)
			d, err := Dial(daemontest.Bounded(t), mdsTestOptions(f))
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
