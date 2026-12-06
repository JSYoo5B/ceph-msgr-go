package cephmsgr

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// The OSD role's public and cluster acceptors against Go peers: a client-
// or OSD-shaped initiating handshake (dialTestOSD) presenting an OSD
// service authorizer sealed with the accepting daemon's rotating OSD
// secret 5.

type peerListenerFixture struct {
	daemon   *OSDDaemon
	listener *OSDPeerListener
	address  OSDAddress
	ring     cephx.Key
}

func newPeerListenerFixture(t *testing.T, messenger OSDMessenger, authorize func(context.Context, OSDPeerIdentity) error) *peerListenerFixture {
	t.Helper()
	f := &peerListenerFixture{daemon: dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")}
	if _, err := f.daemon.WaitRotatingKeys(bounded(t), 0); err != nil {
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
	f.address = OSDAddress{Type: 2, Nonce: 55, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}
	f.listener, err = f.daemon.ListenPeers(OSDPeerListenerOptions{Listener: bound, Messenger: messenger, Addresses: []OSDAddress{f.address}, Authorize: authorize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.listener.Close() })
	return f
}

// publicRequired is what librados and a stock OSD's ms_objecter require
// of an OSD: OSDREPLYMUX and MSG_ADDR2.
const publicRequired = 1<<12 | 1<<59

func (f *peerListenerFixture) dial(t *testing.T, c testOSDConfig) (*testOSD, error) {
	t.Helper()
	c.service, c.secretID, c.ringKey, c.target = cephx.ServiceOSD, 5, f.ring, f.address
	if c.required == 0 && f.listener.options.Messenger == OSDMessengerPublic {
		c.required = publicRequired
	}
	o, err := dialTestOSD(t, f.address.Endpoint.String(), c)
	if err == nil {
		t.Cleanup(func() { o.conn.Close() })
	}
	return o, err
}

func allowPeer(context.Context, OSDPeerIdentity) error { return nil }

func serverIdentFeatures(t *testing.T, frame msgr.Frame) (id, supported, required, flags uint64) {
	t.Helper()
	d := wire.NewDecoder(frame.Segments[0])
	msgr.DecodeAddresses(d)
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
	var seen []OSDPeerIdentity
	f := newPeerListenerFixture(t, OSDMessengerPublic, func(_ context.Context, id OSDPeerIdentity) error {
		seen = append(seen, id)
		return nil
	})
	client, err := f.dial(t, testOSDConfig{client: true, globalID: 4100})
	if err != nil {
		t.Fatal(err)
	}
	server, err := f.listener.Accept(bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	id := server.Identity()
	if id.Messenger != OSDMessengerPublic || id.PeerType != entityTypeClient || id.PeerID != 4100 || !id.IdentityBound ||
		id.Entity != "client.test" || id.GlobalID != 4100 || id.SecretID != 5 || id.Caps.Text != "allow profile osd" ||
		id.Target != f.address || id.Local != f.address.Endpoint || id.Generation == 0 {
		t.Fatal("client identity", id)
	}
	if len(seen) != 1 || seen[0].Generation != 0 || seen[0].Entity != "client.test" {
		t.Fatal("Authorize saw", seen)
	}
	sid, supported, required, flags := serverIdentFeatures(t, client.server)
	if sid != 3 || supported != session.OSDPublicFeatures || required != session.RequiredFeatures || flags != 1 {
		t.Fatalf("SERVER_IDENT id %d supported %#x required %#x flags %d", sid, supported, required, flags)
	}
	if id.Features&(1<<12) == 0 || id.Features&(1<<21) != 0 {
		t.Fatalf("negotiated %#x: OSDREPLYMUX is offered, RESEND_ON_SPLIT is not", id.Features)
	}
	// Part 1 decodes nothing here: even a MOSDMap front that would not
	// decode is delivered raw and the session stays up.
	client.send(t, 1, msgr.OSDMapMessage, []byte{9, 9, 9})
	in, err := server.Next(bounded(t))
	if err != nil || in.Peer != entityTypeClient || in.Type != msgr.OSDMapMessage || string(in.Front) != "\x09\x09\x09" || in.OSDMap != nil || in.Generation != id.Generation {
		t.Fatal("raw delivery", in, err)
	}
	select {
	case <-server.Done():
		t.Fatal("the session ended on an undecoded message", server.Err())
	default:
	}

	// An OSD objecter peer is admitted with its numeric name reported.
	if _, err := f.dial(t, testOSDConfig{osd: 7, globalID: 4200}); err != nil {
		t.Fatal(err)
	}
	osd, err := f.listener.Accept(bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	if id := osd.Identity(); id.PeerType != entityOSD || id.PeerID != 7 || !id.IdentityBound || id.Entity != "osd.7" {
		t.Fatal("OSD identity", id)
	}

	// The peer's end is observed: the session reports it after its queue
	// drained.
	client.conn.Close()
	if _, err := server.Next(bounded(t)); !errors.Is(err, ErrOSDPeerExpired) {
		t.Fatal("after the peer closed", err)
	}
	// The listener's Close ends every published session and the listener.
	f.listener.Close()
	if _, err := osd.Next(bounded(t)); !errors.Is(err, ErrOSDPeerExpired) || !errors.Is(err, ErrClosed) {
		t.Fatal("session after the listener's Close", err)
	}
	if _, err := f.listener.Accept(bounded(t)); !errors.Is(err, ErrClosed) {
		t.Fatal("accept after Close", err)
	}
	if s := f.listener.State(); !s.Closed || s.Accepted != 2 || s.Peers != 0 || s.Messenger != OSDMessengerPublic {
		t.Fatal("state", s)
	}
	f.listener.Close() // idempotent
}

func TestOSDPeerListenersRecordRefusalsWithoutPublishing(t *testing.T) {
	// No Authorize hook denies every identified peer.
	denied := newPeerListenerFixture(t, OSDMessengerPublic, nil)
	if _, err := denied.dial(t, testOSDConfig{client: true, globalID: 4100}); err == nil {
		t.Fatal("a listener without Authorize admitted a peer")
	}
	refusal, err := denied.listener.NextRefusal(bounded(t), 0)
	if err != nil || !refusal.Refused || refusal.Entity != "client.test" || !errors.Is(refusal.Err, ErrOSDPeerDenied) {
		t.Fatal("denial", refusal, err)
	}

	// A client naming another global ID is refused at identification.
	public := newPeerListenerFixture(t, OSDMessengerPublic, allowPeer)
	if _, err := public.dial(t, testOSDConfig{client: true, globalID: 4100, identWrongID: true}); err == nil {
		t.Fatal("a client naming another global ID was admitted")
	}
	refusal, err = public.listener.NextRefusal(bounded(t), 0)
	if err != nil || !refusal.Refused || refusal.Entity != "client.test" {
		t.Fatal("identity refusal", refusal, err)
	}
	// An authorizer sealed with another rotating secret is refused before
	// any identity is known.
	c := testOSDConfig{client: true, globalID: 4100, required: publicRequired}
	c.service, c.secretID, c.ringKey, c.target = cephx.ServiceOSD, 5, acceptKey(0x44), public.address
	if _, err := dialTestOSD(t, public.address.Endpoint.String(), c); err == nil {
		t.Fatal("a foreign authorizer was admitted")
	}
	refusal, err = public.listener.NextRefusal(bounded(t), refusal.Sequence)
	if err != nil || refusal.Stage != string(session.AcceptAuthentication) || refusal.Entity != "" {
		t.Fatal("authorizer refusal", refusal, err)
	}

	// The cluster messenger admits OSD peers only, and requires UID of
	// them.
	cluster := newPeerListenerFixture(t, OSDMessengerCluster, allowPeer)
	if _, err := cluster.dial(t, testOSDConfig{client: true, globalID: 4100, required: 1<<0 | 1<<59}); err == nil {
		t.Fatal("the cluster messenger admitted a client")
	}
	if _, err := cluster.dial(t, testOSDConfig{osd: 7, globalID: 4200, supported: session.Features, required: 1<<0 | 1<<59}); err == nil {
		t.Fatal("the cluster messenger admitted an OSD without UID")
	}
	for _, r := range cluster.listener.State().Recent {
		if !r.Refused || (r.Stage != string(session.AcceptHello) && r.Stage != string(session.AcceptIdentification) && r.Stage != string(session.AcceptAuthentication)) {
			t.Fatal("cluster refusal", r)
		}
	}
	// A peer requiring PGID64 and OSDENC of this OSD, as a stock OSD
	// does, is refused too: part 1 does not offer them (OSDClusterFeatures).
	if _, err := cluster.dial(t, testOSDConfig{osd: 7, globalID: 4200}); err == nil {
		t.Fatal("the cluster messenger admitted a peer requiring PGID64 and OSDENC")
	}
	if s := cluster.listener.State(); s.Accepted != 0 || s.Refused+s.Failed != 3 {
		t.Fatal("cluster refusals", s)
	}
	o, err := cluster.dial(t, testOSDConfig{osd: 7, globalID: 4200, required: 1<<0 | 1<<59})
	if err != nil {
		t.Fatal(err)
	}
	server, err := cluster.listener.Accept(bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	_, supported, required, flags := serverIdentFeatures(t, o.server)
	if supported != session.OSDClusterFeatures || required != session.OSDClusterRequiredFeatures || flags != 1 {
		t.Fatalf("cluster SERVER_IDENT supported %#x required %#x flags %d", supported, required, flags)
	}
	if id := server.Identity(); id.Messenger != OSDMessengerCluster || id.PeerType != entityOSD || id.PeerID != 7 {
		t.Fatal("cluster identity", id)
	}
	// The daemon's Close ends the listener and its sessions.
	cluster.daemon.Close()
	if _, err := server.Next(bounded(t)); !errors.Is(err, ErrOSDPeerExpired) {
		t.Fatal("session after the daemon's Close", err)
	}
	if !cluster.listener.State().Closed {
		t.Fatal("listener outlived the daemon")
	}
}

func TestOSDPeerListenerValidatesItsOptions(t *testing.T) {
	o := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	address := []OSDAddress{{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6800")}}
	for name, options := range map[string]OSDPeerListenerOptions{
		"no messenger": {Addresses: address},
		"hb channel":   {Messenger: 3, Addresses: address},
		"no addresses": {Messenger: OSDMessengerPublic},
		"timeouts":     {Messenger: OSDMessengerCluster, Addresses: address, KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second},
		"pending":      {Messenger: OSDMessengerCluster, Addresses: address, MaxPeers: 1, MaxPendingPeers: 2},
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
