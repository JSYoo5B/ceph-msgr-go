package policy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Synthetic checks of the identity binding of accepted daemon peers
// (CheckIdentity, IdentityBound) against this repository's own connecting
// code, an acceptor of a MGR admitting OSD peers. They are not evidence of
// interoperability with a stock daemon.

type acceptFixture struct {
	messengertest.ServiceTicket
	address ceph.Address
	policy  messenger.AcceptPolicy
	seq     uint64
	mu      sync.Mutex
}

func newAcceptFixture(t *testing.T, kind uint16, mode messenger.ConnectionMode) *acceptFixture {
	f := &acceptFixture{ServiceTicket: messengertest.NewServiceTicket(t, kind)}
	f.address = ceph.Address{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.10:6800")}
	f.policy = messenger.AcceptPolicy{
		Self: 0x10, ServerID: 9001, Addresses: []ceph.Address{f.address}, Mode: mode,
		Peers:    map[uint8]messenger.AcceptPeerFeatures{4: {Supported: MgrOSDPeerFeatures, Required: MgrOSDPeerRequiredFeatures}},
		Verifier: ServiceVerifier(ceph.EntityTypeMgr, f.Lookup), CheckIdentity: CheckIdentity(BindOSD),
		HandshakeLimit: 64 << 10, MessageLimit: 1 << 20,
		GlobalSeq: func() uint64 { f.mu.Lock(); defer f.mu.Unlock(); f.seq++; return f.seq },
		Authorize: func(context.Context, messenger.AcceptedPeer) error { return nil },
	}
	return f
}

type acceptResult struct {
	transport *messenger.Transport
	peer      messenger.AcceptedPeer
	err       error
}

func (f *acceptFixture) accept(server net.Conn) chan acceptResult {
	done := make(chan acceptResult, 1)
	go func() {
		policy := f.policy
		policy.Timeout = 3 * time.Second
		transport, peer, err := messenger.Accept(context.Background(), server, policy)
		done <- acceptResult{transport, peer, err}
	}()
	return done
}

func acceptRefusal(t *testing.T, result acceptResult, stage messenger.AcceptStage, refused bool, cause error) {
	t.Helper()
	if result.transport != nil {
		_ = result.transport.Conn.Close()
		t.Fatal("refused peer was published")
	}
	var accept *messenger.AcceptError
	if !errors.As(result.err, &accept) || accept.Stage != stage || accept.Refused != refused || (cause != nil && !errors.Is(result.err, cause)) {
		t.Fatalf("accept error %v, want stage %s refused %v cause %v", result.err, stage, refused, cause)
	}
}

func daemonSelf(id uint64) DaemonIdentity {
	return DaemonIdentity{
		EntityType: 4,
		ID:         id,
		Addresses: []ceph.Address{
			{Type: 2, Nonce: 91, Endpoint: netip.MustParseAddrPort("192.0.2.30:6802")},
			{Type: 1, Nonce: 91, Endpoint: netip.MustParseAddrPort("192.0.2.30:6803")},
		},
		Supported: MgrOSDPeerFeatures,
		Required:  MgrOSDPeerRequiredFeatures,
	}
}

func dialDaemon(t *testing.T, f *acceptFixture, self DaemonIdentity) (*messenger.Transport, acceptResult, error) {
	t.Helper()
	client, server := messengertest.TCPPair(t)
	done := f.accept(server)
	transport, err := HandshakeDaemon(context.Background(), client, DialOptions{Target: f.address,
		Role:    0x10,
		PeerID:  PeerID(9001),
		Auth:    ServiceAuth{Authorizer: f.Authorizer()},
		Mode:    messenger.CRCMode,
		Limit:   1 << 20,
		Timeout: 3 * time.Second}, self)
	return transport, <-done, err
}

// A daemon connector presents exactly its HELLO type, numeric name, address
// vector and masks, and the acceptor binds the name to the ticket.
func TestHandshakeDaemonPresentsItsIdentity(t *testing.T) {
	for _, kind := range []uint16{cephx.AES, cephx.AES256K} {
		f := newAcceptFixture(t, kind, messenger.CRCMode)
		self := daemonSelf(3)
		transport, result, err := dialDaemon(t, f, self)
		if err != nil || result.err != nil {
			t.Fatal(err, result.err)
		}
		p := result.peer
		if p.PeerType != 4 || p.PeerID != 3 || !slices.Equal(p.Addresses, self.Addresses) || p.PeerSupported != self.Supported ||
			p.PeerRequired != self.Required || p.PeerFlags != 1 || p.PeerCookie != 0 || !IdentityBound(p) {
			t.Fatalf("accepted daemon %+v", p)
		}
		if transport.GlobalID != f.GlobalID || transport.Features != MgrOSDPeerFeatures {
			t.Fatalf("transport global ID %d features %#x", transport.GlobalID, transport.Features)
		}
		_ = transport.Conn.Close()
		_ = result.transport.Conn.Close()
	}
}

// CheckIdentity(ReportOSD) admits an OSD presenting another OSD's numeric name
// and says so; without it the same peer is refused.
func TestAcceptReportsUnboundOSDIdentity(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, messenger.CRCMode)
	f.policy.CheckIdentity = CheckIdentity(ReportOSD)
	transport, result, err := dialDaemon(t, f, daemonSelf(4))
	if err != nil || result.err != nil {
		t.Fatal(err, result.err)
	}
	if result.peer.PeerID != 4 || PeerTicket(result.peer.Auth).EntityID != "3" || IdentityBound(result.peer) {
		t.Fatalf("reported peer %+v", result.peer)
	}
	_ = transport.Conn.Close()
	_ = result.transport.Conn.Close()

	f = newAcceptFixture(t, cephx.AES, messenger.CRCMode)
	f.policy.CheckIdentity = CheckIdentity(ReportOSD)
	f.EntityID = "03"
	if transport, result, _ = dialDaemon(t, f, daemonSelf(3)); transport != nil {
		_ = transport.Conn.Close()
	}
	acceptRefusal(t, result, messenger.AcceptIdentification, true, messenger.ErrPeerIdentity)

	f = newAcceptFixture(t, cephx.AES, messenger.CRCMode)
	if transport, result, _ = dialDaemon(t, f, daemonSelf(4)); transport != nil {
		_ = transport.Conn.Close()
	}
	acceptRefusal(t, result, messenger.AcceptIdentification, true, messenger.ErrPeerIdentity)
}

func TestHandshakeDaemonRefusesAnIncompleteIdentity(t *testing.T) {
	valid := daemonSelf(3)
	for name, mutate := range map[string]func(*DaemonIdentity){
		"no entity type":           func(d *DaemonIdentity) { d.EntityType = 0 },
		"no address":               func(d *DaemonIdentity) { d.Addresses = nil },
		"missing base requirement": func(d *DaemonIdentity) { d.Required = 1 << 9 },
		"requires unsupported":     func(d *DaemonIdentity) { d.Supported = Features; d.Required = MDSMonRequiredFeatures },
		"no MSG_ADDR2":             func(d *DaemonIdentity) { d.Required = 1 << 21 },
		"required beyond us":       func(d *DaemonIdentity) { d.Required |= 1 << 40 },
	} {
		self := valid
		mutate(&self)
		client, server := net.Pipe()
		if err := server.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		_, err := HandshakeDaemon(context.Background(), client, DialOptions{Target: ceph.Address{},
			Role:    4,
			PeerID:  PeerID(3),
			Auth:    ServiceAuth{},
			Mode:    messenger.CRCMode,
			Limit:   1 << 20,
			Timeout: time.Second}, self)
		if err == nil || err.Error() != "ceph messenger: invalid daemon identity" {
			t.Fatalf("%s: expected invalid daemon identity, got %v", name, err)
		}
		if _, readErr := server.Read(make([]byte, 1)); !errors.Is(readErr, io.EOF) {
			t.Fatalf("%s: connection left open", name)
		}
		_ = server.Close()
	}
}

// TestAcceptBindsAMgrPeerToItsTicketGlobalID checks that a MGR peer (a
// stock MGR's tell connection to a daemon) is admitted only when its
// CLIENT_IDENT numeric name is its ticket's global ID, as for a client.
func TestAcceptBindsAMgrPeerToItsTicketGlobalID(t *testing.T) {
	for _, c := range []struct {
		name string
		id   uint64
		ok   bool
	}{{"ticket global ID", 4242, true}, {"other ID", 4243, false}} {
		f := newAcceptFixture(t, cephx.AES, messenger.CRCMode)
		f.PeerType, f.EntityID = uint8(ceph.EntityTypeMgr), "x"
		f.policy.Peers = map[uint8]messenger.AcceptPeerFeatures{uint8(ceph.EntityTypeMgr): {Supported: MDSCommandMgrFeatures, Required: MDSCommandMgrRequiredFeatures}}
		self := DaemonIdentity{EntityType: uint8(ceph.EntityTypeMgr), ID: c.id, Addresses: daemonSelf(0).Addresses, Supported: ^uint64(0), Required: messenger.RequiredFeatures}
		transport, result, err := dialDaemon(t, f, self)
		if c.ok {
			if err != nil || result.err != nil || result.peer.PeerType != uint8(ceph.EntityTypeMgr) || result.peer.PeerID != 4242 {
				t.Fatalf("%s: %+v %v %v", c.name, result.peer, err, result.err)
			}
			_ = transport.Conn.Close()
			_ = result.transport.Conn.Close()
		} else {
			if err == nil {
				_ = transport.Conn.Close()
				t.Fatalf("%s: admitted", c.name)
			}
			acceptRefusal(t, result, messenger.AcceptIdentification, true, messenger.ErrPeerIdentity)
		}
	}
}

func TestManagerPeerTicketAndNumericClaims(t *testing.T) {
	for _, tc := range []struct {
		kind          uint32
		name          string
		gid, id       uint64
		accept, bound bool
	}{
		{ceph.EntityTypeMon, "", 0, 2, true, false},
		{ceph.EntityTypeMon, "", 1, 2, false, false},
		{ceph.EntityTypeMon, "a", 0, 2, false, false},
		{ceph.EntityTypeMDS, "a", 9, ^uint64(0), true, false},
		{ceph.EntityTypeMDS, "a", 9, 9, true, false},
		{ceph.EntityTypeMDS, "a", 0, 9, false, false},
		{ceph.EntityTypeMDS, "", 9, 9, false, false},
		{ceph.EntityTypeMgr, "b", 9, 9, true, true},
		{ceph.EntityTypeMgr, "b", 9, 10, false, false},
	} {
		p := messenger.AcceptedPeer{PeerType: uint8(tc.kind), PeerID: tc.id, Auth: TicketAuth(cephx.PeerTicket{EntityType: tc.kind, EntityID: tc.name, GlobalID: tc.gid})}
		err := CheckIdentity(BindOSD)(p)
		if (err == nil) != tc.accept || err != nil && !errors.Is(err, messenger.ErrPeerIdentity) || IdentityBound(p) != tc.bound {
			t.Fatalf("%+v: %v bound=%t", tc, err, IdentityBound(p))
		}
	}
}
