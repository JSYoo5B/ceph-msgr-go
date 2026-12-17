package osd

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The OSD role's public acceptor against Go peers: a client-
// or OSD-shaped initiating handshake (DialOSDPeer) presenting an OSD
// service authorizer sealed with the accepting daemon's rotating OSD
// secret 5.

type peerListenerFixture struct {
	daemon   *Daemon
	listener *PeerListener
	address  ceph.Address
	ring     cephx.Key
}

func newPeerListenerFixture(t *testing.T, messenger MessengerKind, authorize func(context.Context, PeerIdentity) error) *peerListenerFixture {
	t.Helper()
	f := &peerListenerFixture{daemon: dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")}
	if _, err := f.daemon.WaitRotatingKeys(daemontest.Bounded(t), 0); err != nil {
		t.Fatal(err)
	}
	ring, ok := f.daemon.rotatingKey(5)
	if !ok {
		t.Fatal("rotating OSD secret 5 not held")
	}
	f.ring = ring
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.address = ceph.Address{Type: 2, Nonce: 55, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}
	f.listener, err = f.daemon.ListenPeers(PeerListenerOptions{Listener: bound, Messenger: messenger, Addresses: []ceph.Address{f.address}, Authorize: authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.listener.Close() })
	return f
}

// publicRequired is what librados and a stock OSD's ms_objecter require
// of an OSD: OSDREPLYMUX and MSG_ADDR2.
const publicRequired = 1<<12 | 1<<59

func (f *peerListenerFixture) dial(t *testing.T, c daemontest.OSDPeerConfig) (*daemontest.OSDPeer, error) {
	t.Helper()
	c.Service, c.SecretID, c.RingKey, c.Target = ceph.EntityTypeOSD, 5, f.ring, f.address
	if c.Required == 0 && f.listener.options.Messenger == MessengerPublic {
		c.Required = publicRequired
	}
	o, err := daemontest.DialOSDPeer(t, f.address.Endpoint.String(), c)
	if err == nil {
		t.Cleanup(func() { _ = o.Conn.Close() })
	}
	return o, err
}

func allowPeer(context.Context, PeerIdentity) error { return nil }

func serverIdentFeatures(t *testing.T, frame transport.Frame) (id, supported, required, flags uint64) {
	t.Helper()
	d := wire.NewDecoder(frame.Segments[0])
	codec.DecodeAddresses(d)
	id = d.U64()
	d.U64() // global sequence
	supported, required, flags = d.U64(), d.U64(), d.U64()
	d.U64() // cookie
	if err := d.Done(); err != nil {
		t.Fatal("SERVER_IDENT", err)
	}
	return id, supported, required, flags
}

func TestOSDPublicListenerPublishesClientsAndOSDsAfterIdentification(t *testing.T) {
	var seen []PeerIdentity
	f := newPeerListenerFixture(t, MessengerPublic, func(_ context.Context, id PeerIdentity) error {
		seen = append(seen, id)
		return nil
	})
	client, err := f.dial(t, daemontest.OSDPeerConfig{Client: true, GlobalID: 4100})
	if err != nil {
		t.Fatal(err)
	}
	server, err := f.listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	id := server.Identity()
	if id.Messenger != MessengerPublic || id.PeerType != uint8(ceph.EntityTypeClient) || id.PeerID != 4100 || !id.IdentityBound ||
		id.Entity != "client.test" || id.GlobalID != 4100 || id.SecretID != 5 || id.Caps.Text != "allow profile osd" ||
		id.Target != f.address || id.Local != f.address.Endpoint || id.Generation == 0 {
		t.Fatal("client identity", id)
	}
	if len(seen) != 1 || seen[0].Generation != 0 || seen[0].Entity != "client.test" {
		t.Fatal("Authorize saw", seen)
	}
	sid, supported, required, flags := serverIdentFeatures(t, client.Server)
	if sid != 3 || supported != policy.OSDPublicFeatures || required != messenger.RequiredFeatures || flags != 1 {
		t.Fatalf("SERVER_IDENT id %d supported %#x required %#x flags %d", sid, supported, required, flags)
	}
	if id.Features&(1<<12) == 0 {
		t.Fatalf("negotiated %#x: OSDREPLYMUX is offered", id.Features)
	}
	// Types outside the client operation traffic are delivered raw: even a
	// MOSDMap front that would not decode leaves the session up.
	client.Send(t, 1, ceph.OSDMapMessage, []byte{9, 9, 9})
	in, err := server.Next(daemontest.Bounded(t))
	if err != nil || in.Peer != uint8(ceph.EntityTypeClient) || in.Type != ceph.OSDMapMessage || string(in.Front) != "\x09\x09\x09" || in.OSDMap != nil || in.Generation != id.Generation {
		t.Fatal("raw delivery", in, err)
	}
	select {
	case <-server.Done():
		t.Fatal("the session ended on an undecoded message", server.Err())
	default:
	}

	// An OSD objecter peer is admitted with its numeric name reported.
	if _, err := f.dial(t, daemontest.OSDPeerConfig{Osd: 7, GlobalID: 4200}); err != nil {
		t.Fatal(err)
	}
	osd, err := f.listener.Accept(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if id := osd.Identity(); id.PeerType != uint8(ceph.EntityTypeOSD) || id.PeerID != 7 || !id.IdentityBound || id.Entity != "osd.7" {
		t.Fatal("OSD identity", id)
	}

	// The peer's end is observed: the session reports it after its queue
	// drained.
	_ = client.Conn.Close()
	if _, err := server.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) {
		t.Fatal("after the peer closed", err)
	}
	// The listener's Close ends every published session and the listener.
	_ = f.listener.Close()
	if _, err := osd.Next(daemontest.Bounded(t)); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("session after the listener's Close", err)
	}
	if _, err := f.listener.Accept(daemontest.Bounded(t)); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("accept after Close", err)
	}
	if s := f.listener.State(); !s.Closed || s.Accepted != 2 || s.Peers != 0 || s.Messenger != MessengerPublic {
		t.Fatal("state", s)
	}
	_ = f.listener.Close() // idempotent
}

func TestOSDPeerListenersRecordRefusalsWithoutPublishing(t *testing.T) {
	// No Authorize hook denies every identified peer.
	denied := newPeerListenerFixture(t, MessengerPublic, nil)
	if _, err := denied.dial(t, daemontest.OSDPeerConfig{Client: true, GlobalID: 4100}); err == nil {
		t.Fatal("a listener without Authorize admitted a peer")
	}
	refusal, err := denied.listener.WaitRefusal(daemontest.Bounded(t), 0)
	if err != nil || !refusal.Refused || refusal.Entity != "client.test" || !errors.Is(refusal.Err, ErrPeerDenied) {
		t.Fatal("denial", refusal, err)
	}

	// A client naming another global ID is refused at identification.
	public := newPeerListenerFixture(t, MessengerPublic, allowPeer)
	if _, err := public.dial(t, daemontest.OSDPeerConfig{Client: true, GlobalID: 4100, IdentWrongID: true}); err == nil {
		t.Fatal("a client naming another global ID was admitted")
	}
	refusal, err = public.listener.WaitRefusal(daemontest.Bounded(t), 0)
	if err != nil || !refusal.Refused || refusal.Entity != "client.test" {
		t.Fatal("identity refusal", refusal, err)
	}
	// An authorizer sealed with another rotating secret is refused before
	// any identity is known.
	c := daemontest.OSDPeerConfig{Client: true, GlobalID: 4100, Required: publicRequired}
	c.Service, c.SecretID, c.RingKey, c.Target = ceph.EntityTypeOSD, 5, daemontest.AcceptKey(0x44), public.address
	if _, err := daemontest.DialOSDPeer(t, public.address.Endpoint.String(), c); err == nil {
		t.Fatal("a foreign authorizer was admitted")
	}
	refusal, err = public.listener.WaitRefusal(daemontest.Bounded(t), refusal.Sequence)
	if err != nil || refusal.Stage != string(messenger.AcceptAuthentication) || refusal.Entity != "" {
		t.Fatal("authorizer refusal", refusal, err)
	}

	// The daemon's Close ends the listener.
	_ = public.daemon.Close()
	if !public.listener.State().Closed {
		t.Fatal("listener outlived the daemon")
	}
}

func TestOSDPeerListenerValidatesItsOptions(t *testing.T) {
	o := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	address := []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6800")}}
	for name, options := range map[string]PeerListenerOptions{
		"no messenger": {Addresses: address},
		"hb channel":   {Messenger: 3, Addresses: address},
		"no addresses": {Messenger: MessengerPublic},
		"timeouts":     {Messenger: MessengerPublic, Addresses: address, KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second},
		"pending":      {Messenger: MessengerPublic, Addresses: address, MaxPeers: 1, MaxPendingPeers: 2},
		// The cluster messenger is lossless: Daemon.Cluster.
		"cluster": {Messenger: MessengerCluster, Addresses: address},
	} {
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options.Listener = bound
		if _, err := o.ListenPeers(options); err == nil {
			t.Fatal(name, "accepted")
		}
		if _, err := bound.Accept(); err == nil {
			t.Fatal(name, "left the listener open")
		}
	}
}
