package osd

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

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
	for _, typ := range []uint16{ceph.OSDOpReplyMessage, ceph.TellCommandReplyMessage} {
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
	for _, tc := range []struct {
		name    string
		options HeartbeatListenerOptions
		want    string
	}{
		{"no channel", HeartbeatListenerOptions{Addresses: address}, "unknown heartbeat channel"},
		{"no addresses", HeartbeatListenerOptions{Channel: HeartbeatFront}, "address vector needs 1 to 16 addresses"},
		{"timeouts", HeartbeatListenerOptions{Channel: HeartbeatFront, Addresses: address, KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second}, "invalid listener timeouts"},
		{"pending", HeartbeatListenerOptions{Channel: HeartbeatFront, Addresses: address, MaxPeers: 1, MaxPendingPeers: 2}, "MaxPendingPeers must be between 1 and MaxPeers"},
	} {
		options := tc.options
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options.Listener = bound
		if l, err := o.ListenHeartbeat(options); l != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
			_ = bound.Close()
			t.Fatal(tc.name, err, "want", tc.want)
		}
		// A missed close must fail instead of hanging in Accept.
		_ = bound.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second))
		if _, err := bound.Accept(); !errors.Is(err, net.ErrClosed) {
			_ = bound.Close()
			t.Fatal(tc.name, "listener after refusal", err)
		}
	}
}
