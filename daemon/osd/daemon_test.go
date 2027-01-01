package osd

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The OSD role against Go peers: a synthetic MON (FakeMon), the MGR
// role's presence.Listener as the MGR and another Daemon as the heartbeat
// peer. They share the Go codecs and CephX implementation, so these tests
// check identity, routing, lifetime and cleanup, not wire compatibility;
// the native vectors in internal/proto/osd and the native integration tests
// cover that.

// osdServiceTickets issues the extra tickets of an OSD daemon: MGR and OSD
// service tickets whose blobs are real ticket info for osd.<entity>, sealed
// with the fake MON's rotating secret 5, and an opaque MON ticket.
func osdServiceTickets(entity string) func(cephx.Key, []byte, time.Duration) ([]byte, error) {
	return func(key cephx.Key, encoded []byte, ttl time.Duration) ([]byte, error) {
		if ttl == 0 {
			ttl = time.Hour
		}
		out := wire.Encoder{}
		out.U8(1)
		out.U32(3)
		for _, service := range []uint32{ceph.EntityTypeMgr, ceph.EntityTypeOSD, ceph.EntityTypeMon} {
			e := wire.Encoder{}
			e.U8(1)
			e.Raw(encoded)
			e.U32(uint32(ttl / time.Second))
			e.U32(uint32(ttl % time.Second))
			encrypted, err := key.Seal(4, e.Data)
			if err != nil {
				return nil, err
			}
			blob := wire.Encoder{}
			blob.U8(1)
			blob.U64(5)
			ticket, err := daemontest.PeerTicketInfo(key, encoded, ceph.EntityTypeOSD, entity, 4242)
			if err != nil {
				return nil, err
			}
			blob.Bytes(ticket)
			out.U32(service)
			out.U8(1)
			out.Bytes(encrypted)
			out.U8(0)
			out.Bytes(blob.Data)
		}
		return out.Data, nil
	}
}

func newFakeOSDMon(t *testing.T, id, ticketEntity string) *daemontest.FakeMon {
	f := daemontest.NewFakeMon(t)
	f.Entity, f.Name, f.Services = ceph.EntityTypeOSD, id, cephx.OSDDaemonServices
	f.ExtraTickets = osdServiceTickets(ticketEntity)
	f.ServerFeatures = policy.OSDMonFeatures
	return f
}

var testOSDPublic = []ceph.Address{{Type: 2, Nonce: 1234, Endpoint: netip.MustParseAddrPort("192.0.2.40:6800")}, {Type: 1, Nonce: 1234, Endpoint: netip.MustParseAddrPort("192.0.2.40:6801")}}

func dialTestOSDDaemon(t *testing.T, f *daemontest.FakeMon, id string, methods ...messenger.Compression) *Daemon {
	t.Helper()
	return dialOSDWithLimit(t, f, id, 0, methods...)
}

func dialOSDWithLimit(t *testing.T, f *daemontest.FakeMon, id string, limit uint32, methods ...messenger.Compression) *Daemon {
	t.Helper()
	key, _ := clienttest.CredentialKey(t)
	options := Options{MaxFrameSize: limit, Compression: methods, Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd." + id, Key: key, PublicAddresses: testOSDPublic,
		ConnectTimeout: 2 * time.Second, KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				client, peer := net.Pipe()
				f.Serve(peer)
				return client, nil
			}
			var d net.Dialer
			return d.DialContext(ctx, network, endpoint)
		}}
	o, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close() })
	return o
}

func TestDialOSDDaemonRefusesInvalidIdentities(t *testing.T) {
	key, _ := clienttest.CredentialKey(t)
	for name, options := range map[string]Options{
		"not an OSD":       {Identity: "mgr.x", PublicAddresses: testOSDPublic},
		"leading zero":     {Identity: "osd.07", PublicAddresses: testOSDPublic},
		"negative":         {Identity: "osd.-1", PublicAddresses: testOSDPublic},
		"no address":       {Identity: "osd.1"},
		"blank address":    {Identity: "osd.1", PublicAddresses: []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("0.0.0.0:6800")}}},
		"bad address type": {Identity: "osd.1", PublicAddresses: []ceph.Address{{Type: 3, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}}},
	} {
		options.Monitors, options.Key = []string{daemontest.FakeMonEndpoint}, key
		options.DialContext = func(context.Context, string, string) (net.Conn, error) {
			t.Fatal(name, "dialed")
			return nil, nil
		}
		if _, err := Dial(context.Background(), options); err == nil {
			t.Fatal(name, "accepted")
		}
	}
}

func TestOSDDaemonPresentsItsIdentityAndRelaysControlMessages(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	if id := o.Identity(); id.Entity != "osd.3" || id.ID != 3 || id.GlobalID != 4242 {
		t.Fatal("identity", id)
	}
	m, err := o.Monitor(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	conn := f.Next(t)
	f.Mu.Lock()
	hello, idents := append([]uint8(nil), f.Hello...), append([]daemontest.ClientIdent(nil), f.Idents...)
	f.Mu.Unlock()
	if len(hello) == 0 || hello[0] != uint8(ceph.EntityTypeOSD) || len(idents) == 0 || !reflect.DeepEqual(idents[0].Addresses, testOSDPublic) {
		t.Fatal("presented identity", hello, idents)
	}
	if o.State().Monitor.Features == 0 || m.Features() == 0 {
		t.Fatal("no negotiated features")
	}
	down := cephosd.OSDMarkMeDown{PaxosVersion: 41, FSID: f.Fsid, TargetOSD: 3, TargetAddrs: testOSDPublic, Epoch: 41, RequestAck: true}
	if err := m.SendMarkMeDown(daemontest.Bounded(t), down); err != nil {
		t.Fatal(err)
	}
	if err := m.SendFull(daemontest.Bounded(t), cephosd.OSDFull{PaxosVersion: 41, MapEpoch: 41, State: 2}); err != nil {
		t.Fatal(err)
	}
	want, _ := osdproto.EncodeOSDMarkMeDown(down, 1<<20)
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.Mu.Lock()
		got := append([]message.Message(nil), f.Received...)
		f.Mu.Unlock()
		var types []uint16
		for _, m := range got {
			if m.Type != ceph.SubscribeMessage {
				types = append(types, m.Type)
			}
		}
		if len(types) == 2 {
			if types[0] != ceph.OSDMarkMeDownMessage || types[1] != ceph.OSDFullMessage {
				t.Fatal("sent types", types)
			}
			for _, m := range got {
				if m.Type == ceph.OSDMarkMeDownMessage && (string(m.Front) != string(want.Front) || m.Version != 4 || m.CompatVersion != 3) {
					t.Fatal("MOSDMarkMeDown differs from the encoder")
				}
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("MON received", types)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The MON's echo is decoded; an unknown type is delivered raw, in order.
	if err := conn.Push(want); err != nil {
		t.Fatal(err)
	}
	if err := conn.Push(message.Message{Type: 999, Version: 3, CompatVersion: 1, Front: []byte{7}}); err != nil {
		t.Fatal(err)
	}
	echo, err := m.Next(daemontest.Bounded(t))
	if err != nil || echo.Peer != uint8(ceph.EntityTypeMon) || echo.MarkMeDown == nil || !reflect.DeepEqual(*echo.MarkMeDown, down) {
		t.Fatal("echo", echo, err)
	}
	raw, err := m.Next(daemontest.Bounded(t))
	if err != nil || raw.Type != 999 || string(raw.Front) != "\x07" || raw.MarkMeDown != nil {
		t.Fatal("raw", raw, err)
	}
	// A malformed message of a decoded type ends the session; the handle
	// then reports the end and refuses sends without writing.
	if err := conn.Push(message.Message{Type: ceph.OSDScrub2Message, Version: 1, CompatVersion: 1, Front: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Next(daemontest.Bounded(t)); !errors.Is(err, ErrMonitorExpired) {
		t.Fatal("after malformed MOSDScrub2", err)
	}
	if err := m.SendFull(daemontest.Bounded(t), cephosd.OSDFull{}); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send through an ended session", err)
	}
	// The daemon reconnects with the same identity and sends nothing on
	// the consumer's behalf.
	next, err := o.Monitor(daemontest.Bounded(t))
	if err != nil || next.Generation() <= m.Generation() {
		t.Fatal("replacement session", err)
	}
}

func TestOSDDaemonRefusesContentThePinnedEncoderCannotWrite(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	m, err := o.Monitor(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SendBoot(daemontest.Bounded(t), cephosd.OSDBoot{Superblock: []byte{11, 5, 9, 0, 0, 0}}); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("truncated superblock", err)
	}
	pg := ceph.PGID{Pool: 1, Seed: 2}
	if err := m.SendPGTemp(daemontest.Bounded(t), cephosd.OSDPGTemp{PGTemp: []cephosd.PGTempEntry{{PG: pg}, {PG: pg}}}); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("duplicate pg_temp key", err)
	}
}

// testManager is a Go MGR daemon of a FakeMon, listening on loopback and
// admitting every peer, for the OSD's MGR session.
func testManager(t *testing.T) (*mgr.Daemon, presence.Listener) {
	t.Helper()
	return testManagerWithLimit(t, 0)
}

func testManagerWithLimit(t *testing.T, limit uint32) (*mgr.Daemon, presence.Listener) {
	t.Helper()
	o := daemontest.NewFakeMon(t).Options()
	d, err := mgr.Dial(context.Background(), mgr.Options{MaxFrameSize: limit, Monitors: o.Monitors, Identity: o.Identity, Key: o.Key, ConnectTimeout: o.ConnectTimeout,
		KeepaliveInterval: o.KeepaliveInterval, KeepaliveTimeout: o.KeepaliveTimeout, DialContext: o.DialContext})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if _, err := d.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
	l, err := d.Listen(presence.ListenerOptions{Listener: bound, Addresses: []ceph.Address{{Type: 2, Nonce: 31, Endpoint: endpoint}},
		Authorize: func(context.Context, presence.PeerIdentity) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return d, l
}

func TestOSDManagerSessionOpensAndReceivesConfigure(t *testing.T) {
	manager, listener := testManager(t)
	f := newFakeOSDMon(t, "3", "3")
	o := dialTestOSDDaemon(t, f, "3")
	addresses := listener.State().Advertised
	// The MGR publishes its side before the OSD checks SERVER_IDENT; the
	// OSD then drops the connection.
	if _, err := o.DialManager(daemontest.Bounded(t), presence.ManagerDial{GlobalID: 4243, Addresses: addresses}); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("a MGR naming another global ID was admitted")
	}
	stale, err := listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	<-stale.Done()
	s, err := o.DialManager(daemontest.Bounded(t), presence.ManagerDial{GlobalID: manager.Identity().GlobalID, Addresses: addresses})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if id := peer.Identity(); id.Entity != "osd.3" || id.PeerID != 3 || !reflect.DeepEqual(slices.Clone(id.Addresses), testOSDPublic) {
		t.Fatal("MGR saw", id)
	}
	if err := s.SendOpen(daemontest.Bounded(t), presence.ManagerOpen{Config: []byte("config"), ConfigDefaults: []byte("defaults")}); err != nil {
		t.Fatal(err)
	}
	in, err := peer.Next(daemontest.Bounded(t))
	if err != nil || in.Open == nil || in.Open.DaemonName != "3" || in.Open.ServiceDaemon || in.Open.ServiceName != "" || string(in.Open.Config) != "config" || string(in.Open.ConfigDefaults) != "defaults" {
		t.Fatal("open", in, err)
	}
	if err := peer.Configure(daemontest.Bounded(t), cephmgr.MgrConfigureData{StatsPeriod: 5, StatsThreshold: 2}); err != nil {
		t.Fatal(err)
	}
	c, err := s.Next(daemontest.Bounded(t))
	if err != nil || c.Peer != uint8(ceph.EntityTypeMgr) || c.MgrConfigure == nil || c.MgrConfigure.StatsPeriod != 5*time.Second {
		t.Fatal("configure", c, err)
	}
	// Reports are checked against the session's declarations before they
	// are sent: a stock MGR aborts on packed counters it cannot read.
	packed := func(values ...uint64) []byte {
		e := wire.Encoder{}
		for _, v := range values {
			e.U64(v)
		}
		out := wire.Encoder{}
		out.Struct(1, 1, e.Data)
		return out.Data
	}
	declare := []cephmgr.MgrPerfCounterType{{Version: 3, Path: "osd.op", Type: 2, Priority: 5}}
	for name, r := range map[string]cephmgr.MgrDaemonReport{
		"empty packed":         {DaemonName: "3"},
		"missing value":        {DaemonName: "3", Declare: declare, Packed: packed()},
		"value without a path": {DaemonName: "3", Packed: packed(1)},
	} {
		if err := s.SendReport(daemontest.Bounded(t), r); !errors.Is(err, ceph.ErrDaemonClientContent) {
			t.Fatal(name, err)
		}
	}
	// A report the encoder refuses, or one never written, leaves the
	// declarations as they were: the value of a path the MGR never saw
	// declared is still refused, and the corrected report declares it.
	badMetric := cephmgr.MgrDaemonReport{DaemonName: "3", Declare: declare, Packed: packed(7), MetricReport: &cephmgr.MgrMetricPayload{Type: 7, Payload: []byte{1, 1, 0, 0, 0, 0}}}
	if err := s.SendReport(daemontest.Bounded(t), badMetric); !errors.Is(err, cephmgr.ErrMgrReportContent) {
		t.Fatal("encoder refusal", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.SendReport(canceled, cephmgr.MgrDaemonReport{DaemonName: "3", Declare: declare, Packed: packed(7)}); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("canceled send", err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Packed: packed(7)}); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("an unsent declaration was kept", err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Declare: declare, Packed: packed(7)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Packed: packed()}); !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("a declared path without its value", err)
	}
	if err := s.SendReport(daemontest.Bounded(t), cephmgr.MgrDaemonReport{DaemonName: "3", Packed: packed(8)}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{7, 8} {
		in, err := peer.Next(daemontest.Bounded(t))
		if err != nil || in.Report == nil || len(in.Report.Counters) != 1 || in.Report.Counters[0].Path != "osd.op" || in.Report.Counters[0].Value != want {
			t.Fatal("report", in, err)
		}
	}
	// Closing the daemon ends the MGR session and joins it.
	_ = o.Close()
	select {
	case <-s.Done():
	default:
		t.Fatal("MGR session outlived the daemon's Close")
	}
	if _, err := s.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("after Close", err)
	}
	if err := s.SendOpen(daemontest.Bounded(t), presence.ManagerOpen{}); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("send after Close", err)
	}
}

type heartbeatPair struct {
	server, client *Daemon
	listener       *HeartbeatListener
	address        ceph.Address
}

func newHeartbeatPair(t *testing.T, clientTicket string, authorize func(context.Context, HeartbeatIdentity) error) *heartbeatPair {
	t.Helper()
	p := &heartbeatPair{server: dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3"), client: dialTestOSDDaemon(t, newFakeOSDMon(t, "7", clientTicket), "7")}
	if _, err := p.server.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p.address = ceph.Address{Type: 2, Nonce: 99, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}
	p.listener, err = p.server.ListenHeartbeat(HeartbeatListenerOptions{Listener: bound, Channel: HeartbeatBack, Addresses: []ceph.Address{p.address}, Authorize: authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.listener.Close() })
	return p
}

var testHeartbeatSelf = []ceph.Address{{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("127.0.0.1:0")}}

func allowHeartbeat(context.Context, HeartbeatIdentity) error { return nil }

func TestOSDHeartbeatSessionsExchangePingsAndReportIdentity(t *testing.T) {
	p := newHeartbeatPair(t, "7", allowHeartbeat)
	// The listener publishes its side before the dialer checks
	// SERVER_IDENT; the dialer then drops the connection.
	if _, err := p.client.DialHeartbeat(daemontest.Bounded(t), HeartbeatBack, 4, p.address, testHeartbeatSelf); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("a peer naming another OSD ID was admitted")
	}
	stale, err := p.listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stale.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("dropped session", err)
	}
	client, err := p.client.DialHeartbeat(daemontest.Bounded(t), HeartbeatBack, 3, p.address, testHeartbeatSelf)
	if err != nil {
		t.Fatal(err)
	}
	server, err := p.listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, typ := range []uint16{0x2b, 0x62} {
		for _, pair := range [][2]*HeartbeatSession{{server, client}, {client, server}} {
			raw := message.Message{Type: typ, Version: 1, CompatVersion: 1, Transaction: 17, Front: []byte("raw")}
			if err := pair[0].peer.send(daemontest.Bounded(t), raw); err != nil {
				t.Fatal(err)
			}
			if got, err := pair[1].Next(daemontest.Bounded(t)); err != nil || got.Type != typ || got.Transaction != 17 || string(got.Front) != "raw" {
				t.Fatal(got, err)
			}
		}
	}
	sid, cid := server.Identity(), client.Identity()
	if !sid.Accepted || sid.Channel != HeartbeatBack || sid.PeerID != 7 || !sid.IdentityBound || sid.Entity != "osd.7" ||
		sid.Caps.Text != "allow profile osd" || !reflect.DeepEqual(sid.Addresses, testHeartbeatSelf) || sid.Target != p.address ||
		sid.Local != p.address.Endpoint || sid.Remote != cid.Local {
		t.Fatal("accepted identity", sid)
	}
	if cid.Accepted || cid.PeerID != 3 || cid.IdentityBound || cid.Remote != p.address.Endpoint || cid.Features != sid.Features {
		t.Fatal("dialed identity", cid)
	}
	delta := osdproto.SpanOf(-2500 * time.Microsecond)
	ping := cephosd.OSDPing{FSID: [16]byte{1}, MapEpoch: 9, Op: cephosd.OSDPingPing, PingStamp: ceph.UTime{Seconds: 5, Nanoseconds: 6}, UpFrom: 8,
		MonoPingStamp: osdproto.SpanOf(time.Second), MonoSendStamp: osdproto.SpanOf(2 * time.Second), DeltaUB: &delta, Padding: HeartbeatPadding(2000)}
	if err := client.SendPing(daemontest.Bounded(t), ping); err != nil {
		t.Fatal(err)
	}
	in, err := server.Next(daemontest.Bounded(t))
	if err != nil || in.Peer != uint8(ceph.EntityTypeOSD) || in.Ping == nil || !reflect.DeepEqual(*in.Ping, ping) || len(in.Front) != 2000+4+4+16+9 {
		t.Fatal("received ping", in.Ping, len(in.Front), err)
	}
	reply := ping
	reply.Op, reply.DeltaUB = cephosd.OSDPingReply, nil
	if err := server.SendPing(daemontest.Bounded(t), reply); err != nil {
		t.Fatal(err)
	}
	if in, err := client.Next(daemontest.Bounded(t)); err != nil || in.Ping == nil || in.Ping.Op != cephosd.OSDPingReply {
		t.Fatal("received reply", in, err)
	}
	// The dialer's end is observed, never judged: the accepted session
	// reports its end and refuses sends without writing.
	_ = client.Close()
	if _, err := server.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("after the peer closed", err)
	}
	if err := server.SendPing(daemontest.Bounded(t), reply); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("send after the peer closed", err)
	}
	// The server daemon's Close ends its listener.
	_ = p.server.Close()
	if _, err := p.listener.Accept(daemontest.Bounded(t)); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("accept after the daemon's Close", err)
	}
	if !p.listener.State().Closed {
		t.Fatal("listener outlived the daemon")
	}
}

func TestOSDHeartbeatListenerReportsAnUnboundIdentityAndRecordsRefusals(t *testing.T) {
	// A ticket for osd.8 presenting numeric name 7 is admitted with the
	// disagreement reported, as a stock OSD admits it.
	p := newHeartbeatPair(t, "8", allowHeartbeat)
	client, err := p.client.DialHeartbeat(daemontest.Bounded(t), HeartbeatBack, 3, p.address, testHeartbeatSelf)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(client)
	server, err := p.listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if id := server.Identity(); id.PeerID != 7 || id.IdentityBound || id.Entity != "osd.8" {
		t.Fatal("unbound identity", id)
	}

	denied := newHeartbeatPair(t, "7", nil)
	if _, err := denied.client.DialHeartbeat(daemontest.Bounded(t), HeartbeatBack, 3, denied.address, testHeartbeatSelf); err == nil {
		t.Fatal("a listener without Authorize admitted a peer")
	}
	refusal, err := denied.listener.WaitRefusal(daemontest.Bounded(t), 0)
	if err != nil || !refusal.Refused || refusal.Entity != "osd.7" || !errors.Is(refusal.Err, ErrPeerDenied) {
		t.Fatal("refusal", refusal, err)
	}
	if s := denied.listener.State(); s.Accepted != 0 || s.Refused != 1 {
		t.Fatal("state", s)
	}
}

func TestOSDHeartbeatListenerValidatesItsOptions(t *testing.T) {
	o := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	address := []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6802")}}
	for name, options := range map[string]HeartbeatListenerOptions{
		"no channel":   {Addresses: address},
		"no addresses": {Channel: HeartbeatFront},
		"timeouts":     {Channel: HeartbeatFront, Addresses: address, KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second},
		"pending":      {Channel: HeartbeatFront, Addresses: address, MaxPeers: 1, MaxPendingPeers: 2},
	} {
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options.Listener = bound
		if _, err := o.ListenHeartbeat(options); err == nil {
			t.Fatal(name, "accepted")
		}
		if _, err := bound.Accept(); err == nil {
			t.Fatal(name, "left the listener open")
		}
	}
}

// TestOSDControlKeepsEveryRawSegment delivers a message of a type the
// library does not decode with all three segments, as owned copies.
func TestOSDControlKeepsEveryRawSegment(t *testing.T) {
	m := message.Message{Type: 0x7fff, Version: 2, CompatVersion: 1, Front: []byte("front"), Middle: []byte("middle"), Data: []byte("data")}
	out, err := decodeOSDControl(m, uint8(ceph.EntityTypeMon), 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	m.Front[0], m.Middle[0], m.Data[0] = 'x', 'x', 'x'
	if string(out.Front) != "front" || string(out.Middle) != "middle" || string(out.Data) != "data" || out.Version != 2 || out.CompatVersion != 1 {
		t.Fatalf("delivered %+v", out)
	}
}

func TestOSDSharedEncoderRefusalsAreOSDControlContent(t *testing.T) {
	if err := osdContent(nil); err != nil {
		t.Fatal(err)
	}
	_, err := mon.SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap"}, {What: "osdmap"}}, "", 0)
	if err := osdContent(err); !errors.Is(err, cephosd.ErrOSDControlContent) || !errors.Is(err, ceph.ErrDaemonClientContent) {
		t.Fatal("subscribe refusal", err)
	}
	_, err = mgrproto.EncodeMgrDaemonOpen("3", "", make([]byte, 1024), nil, 1024)
	if err := osdContent(err); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("open refusal", err)
	}
}

// DialManager tries a snapshot of its addresses: a DialContext that changes
// a later entry of the caller's vector while the first candidate fails does
// not change the fallback.
func TestOSDDialManagerTriesTheAddressSnapshot(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	addresses := []ceph.Address{
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.6:6800")},
		{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.7:6800")},
	}
	var mu sync.Mutex
	var dialed []string
	key, _ := clienttest.CredentialKey(t)
	options := Options{Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd.3", Key: key, PublicAddresses: testOSDPublic,
		ConnectTimeout: 2 * time.Second, KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				client, peer := net.Pipe()
				f.Serve(peer)
				return client, nil
			}
			mu.Lock()
			dialed = append(dialed, endpoint)
			mu.Unlock()
			addresses[1].Endpoint = netip.MustParseAddrPort("192.0.2.8:6800")
			return nil, errors.New("refused")
		}}
	o, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = o.Close() })
	if _, err := o.DialManager(daemontest.Bounded(t), presence.ManagerDial{GlobalID: 4243, Addresses: addresses}); err == nil {
		t.Fatal("MGR session over refused addresses")
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(dialed, []string{"192.0.2.6:6800", "192.0.2.7:6800"}) {
		t.Fatalf("dialed %v", dialed)
	}
}

func TestMonitorStateDuringReplacement(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	d := dialTestOSDDaemon(t, f, "3")
	daemontest.CheckMonitorReplacement(t, f, func() (uint64, uint64, bool) {
		m := d.State().Monitor
		return m.Generation, m.Features, m.Ready
	})
}

// Hold the first report at the transport after the MGR handshake.
type heldReportConn struct {
	net.Conn
	armed            atomic.Bool
	entered, release chan struct{}
}

func (c *heldReportConn) Write(b []byte) (int, error) {
	if c.armed.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
	}
	return c.Conn.Write(b)
}

type reportWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (w *reportWaitContext) Done() <-chan struct{} {
	w.once.Do(func() { close(w.waiting) })
	return w.Context.Done()
}

func TestSendReportCancellationBehindWriter(t *testing.T) {
	manager, listener := testManager(t)
	f := newFakeOSDMon(t, "3", "3")
	key, _ := clienttest.CredentialKey(t)
	held := &heldReportConn{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(held.release) })
	ctx := daemontest.Bounded(t)
	o, err := Dial(ctx, Options{Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd.3", Key: key, PublicAddresses: testOSDPublic, ConnectTimeout: 3 * time.Second,
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint == daemontest.FakeMonEndpoint {
				c, p := net.Pipe()
				f.Serve(p)
				return c, nil
			}
			var d net.Dialer
			c, err := d.DialContext(ctx, network, endpoint)
			if err != nil {
				return nil, err
			}
			held.Conn = c
			return held, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	defer release()
	s, err := o.DialManager(ctx, presence.ManagerDial{GlobalID: manager.Identity().GlobalID, Addresses: listener.State().Advertised})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	held.armed.Store(true)
	r := cephmgr.MgrDaemonReport{DaemonName: "3", Packed: []byte{1, 1, 0, 0, 0, 0}}
	first := make(chan error, 1)
	go func() { first <- s.SendReport(ctx, r) }()
	select {
	case <-held.entered:
	case err := <-first:
		t.Fatal("report did not block", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	base, cancel := context.WithCancel(ctx)
	defer cancel()
	wait := &reportWaitContext{Context: base, waiting: make(chan struct{})}
	second := make(chan error, 1)
	go func() { second <- s.SendReport(wait, r) }()
	select {
	case <-wait.waiting:
	case <-ctx.Done():
		t.Fatal("report did not start a cancellable wait")
	}
	cancel()
	select {
	case err := <-second:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("report waited for a blocked writer")
	}
	release()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if got, err := peer.Next(ctx); err != nil || got.Report == nil {
		t.Fatal(got, err)
	}
}

func TestRejectV1PeerTargets(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	key, _ := clienttest.CredentialKey(t)
	var attempts atomic.Int32
	o, err := Dial(t.Context(), Options{Monitors: []string{daemontest.FakeMonEndpoint}, Identity: "osd.3", Key: key, PublicAddresses: testOSDPublic,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != daemontest.FakeMonEndpoint {
				attempts.Add(1)
				return nil, errors.New("unexpected dial")
			}
			c, p := net.Pipe()
			f.Serve(p)
			return c, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	cluster, err := o.Cluster(ClusterOptions{Addresses: testOSDPublic})
	if err != nil {
		t.Fatal(err)
	}
	v1 := testOSDPublic[1]
	for name, dial := range map[string]func() error{
		"heartbeat": func() error {
			_, err := o.DialHeartbeat(t.Context(), HeartbeatBack, 1, v1, []ceph.Address{v1})
			return err
		},
		"cluster": func() error { _, err := cluster.Dial(t.Context(), []ceph.Address{v1}); return err },
	} {
		t.Run(name, func(t *testing.T) {
			if err := dial(); err == nil || !strings.Contains(err.Error(), "msgr2") || attempts.Load() != 0 {
				t.Fatal(err)
			}
		})
	}
}

func TestDaemonMinimumRelease(t *testing.T) {
	for _, major := range []byte{19, 20, 21} {
		t.Run(fmt.Sprint(major), func(t *testing.T) {
			f := newFakeOSDMon(t, "3", "3")
			f.SetRelease(major)
			d, err := Dial(daemontest.Bounded(t), Options{Monitors: f.Options().Monitors, Key: f.Options().Key, Identity: "osd.3", PublicAddresses: testOSDPublic, DialContext: f.Options().DialContext})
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
