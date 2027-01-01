package messenger

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// noDial and noAuthenticator complete a dialing policy whose test drives
// the accepting decisions alone.
func noDial(context.Context, ceph.Address) (net.Conn, error) {
	return nil, errors.New("synthetic endpoint does not dial")
}

func noAuthenticator() (Authenticator, error) {
	return nil, errors.New("synthetic endpoint does not authenticate")
}

var (
	lowAddress  = ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}
	highAddress = ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:3300")}
)

// decisionRegistry is a registry of lowAddress without connections.
func decisionRegistry(t *testing.T, policy LosslessPolicy) *Lossless {
	t.Helper()
	c := LosslessConfig{Self: 1, PeerType: 1, Addresses: []ceph.Address{lowAddress}, Supported: testPeerFeatures,
		Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Policy: policy}
	if !policy.server() {
		c.Dial, c.Authenticator = noDial, noAuthenticator
	}
	r, err := NewLossless(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

// decisionLink is a link of r to highAddress whose generation 1 was
// established with an earlier peer instance.
func decisionLink(r *Lossless, state linkState) *Link {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.newLinkLocked([]ceph.Address{highAddress})
	l.state, l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = state, 1, 2, 1, 5
	l.identity.Generation, l.identity.PeerID, l.established = 1, 50, true
	return l
}

func idleTransport(t *testing.T) *Transport {
	client, server := messengertest.TCPPair(t)
	t.Cleanup(func() { _ = client.Close() })
	return &Transport{Conn: server, reader: transport.NewReader(server, 1<<16), writer: transport.NewWriter(server, 1<<16)}
}
