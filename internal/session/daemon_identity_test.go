package session

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

func daemonSelf(id uint64) DaemonIdentity {
	return DaemonIdentity{
		EntityType: 4,
		ID:         id,
		Addresses: []msgr.Address{
			{Type: 2, Nonce: 91, Endpoint: netip.MustParseAddrPort("192.0.2.30:6802")},
			{Type: 1, Nonce: 91, Endpoint: netip.MustParseAddrPort("192.0.2.30:6803")},
		},
		Supported: MgrOSDPeerFeatures,
		Required:  MgrOSDPeerRequiredFeatures,
	}
}

func dialDaemon(t *testing.T, f *acceptFixture, self DaemonIdentity) (*Transport, error, acceptResult) {
	t.Helper()
	client, server := tcpPair(t)
	done := f.accept(server)
	transport, err := HandshakeDaemon(context.Background(), client, f.address, 0x10, 9001, ServiceAuth{Authorizer: f.authorizer()}, self, CRCMode, 1<<20, 3*time.Second)
	return transport, err, <-done
}

// A daemon connector presents exactly its HELLO type, numeric name, address
// vector and masks, and the acceptor binds the name to the ticket.
func TestHandshakeDaemonPresentsItsIdentity(t *testing.T) {
	for _, kind := range []uint16{cephx.AES, cephx.AES256K} {
		f := newAcceptFixture(t, kind, CRCMode)
		self := daemonSelf(3)
		transport, err, result := dialDaemon(t, f, self)
		if err != nil || result.err != nil {
			t.Fatal(err, result.err)
		}
		p := result.peer
		if p.PeerType != 4 || p.PeerID != 3 || !slices.Equal(p.Addresses, self.Addresses) || p.PeerSupported != self.Supported ||
			p.PeerRequired != self.Required || p.PeerFlags != sessionFlagLossy || p.PeerCookie != 0 || !p.IdentityBound {
			t.Fatalf("accepted daemon %+v", p)
		}
		if transport.GlobalID != f.globalID || transport.Features != MgrOSDPeerFeatures {
			t.Fatalf("transport global ID %d features %#x", transport.GlobalID, transport.Features)
		}
		transport.Conn.Close()
		result.transport.Conn.Close()
	}
}

// ReportOSDIdentity admits an OSD presenting another OSD's numeric name and
// says so; without it the same peer is refused.
func TestAcceptReportsUnboundOSDIdentity(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, CRCMode)
	f.policy.ReportOSDIdentity = true
	transport, err, result := dialDaemon(t, f, daemonSelf(4))
	if err != nil || result.err != nil {
		t.Fatal(err, result.err)
	}
	if result.peer.PeerID != 4 || result.peer.Ticket.EntityID != "3" || result.peer.IdentityBound {
		t.Fatalf("reported peer %+v", result.peer)
	}
	transport.Conn.Close()
	result.transport.Conn.Close()

	f = newAcceptFixture(t, cephx.AES, CRCMode)
	f.policy.ReportOSDIdentity = true
	f.osdID = "03"
	if transport, _, result = dialDaemon(t, f, daemonSelf(3)); transport != nil {
		transport.Conn.Close()
	}
	acceptRefusal(t, result, AcceptIdentification, true, ErrPeerIdentity)

	f = newAcceptFixture(t, cephx.AES, CRCMode)
	if transport, _, result = dialDaemon(t, f, daemonSelf(4)); transport != nil {
		transport.Conn.Close()
	}
	acceptRefusal(t, result, AcceptIdentification, true, ErrPeerIdentity)
}

func TestHandshakeDaemonRefusesAnIncompleteIdentity(t *testing.T) {
	valid := daemonSelf(3)
	for name, mutate := range map[string]func(*DaemonIdentity){
		"no entity type":     func(d *DaemonIdentity) { d.EntityType = 0 },
		"no address":         func(d *DaemonIdentity) { d.Addresses = nil },
		"no MSG_ADDR2":       func(d *DaemonIdentity) { d.Required = 1 << 21 },
		"required beyond us": func(d *DaemonIdentity) { d.Required |= 1 << 40 },
	} {
		self := valid
		mutate(&self)
		client, server := net.Pipe()
		_, err := HandshakeDaemon(context.Background(), client, msgr.Address{}, 4, 3, ServiceAuth{}, self, CRCMode, 1<<20, time.Second)
		if err == nil {
			t.Fatalf("%s: admitted", name)
		}
		if _, readErr := server.Read(make([]byte, 1)); !errors.Is(readErr, net.ErrClosed) && readErr == nil {
			t.Fatalf("%s: connection left open", name)
		}
		server.Close()
	}
}
