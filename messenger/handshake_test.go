package messenger

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

func TestAuthenticatedHandshakeAndContextLifetime(t *testing.T) {
	client, server := net.Pipe()
	a := fixtureAuthData()
	peerDone := make(chan error, 1)
	go func() { peerDone <- handshakePeer(server, a, messengertest.PeerConfig{Mode: 2, ServerFlags: 1}) }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tr, err := testHandshake(ctx, client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, a, SecureMode, 4096, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(tr.Conn)
	cancel()
	if err := tr.writer.Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal("Dial context closed established connection", err)
	}
	if err := <-peerDone; err != nil {
		t.Fatal(err)
	}
}

func TestHandshakeRejectsTamperingAndDowngrade(t *testing.T) {
	for _, tc := range []struct {
		bad  bool
		mode uint32
	}{{true, 2}, {false, 1}} {
		client, server := net.Pipe()
		a := fixtureAuthData()
		done := make(chan error, 1)
		go func() {
			done <- handshakePeer(server, a, messengertest.PeerConfig{BadSignature: tc.bad, Mode: tc.mode, ServerFlags: 1})
		}()
		_, err := testHandshake(context.Background(), client, ceph.Address{Type: 2}, 1, 0, a, SecureMode, 4096, time.Second)
		if err == nil {
			t.Fatal("unsafe handshake accepted")
		}
		if tc.bad && !errors.Is(err, transport.ErrAuthentication) {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			peertest.Check(t, err)
		}
	}
}

func TestHandshakeCancellation(t *testing.T) {
	client, server := net.Pipe()
	defer cleanuptest.Close(server)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := testHandshake(ctx, client, ceph.Address{Type: 2}, 1, 0, fixtureAuthData(), SecureMode, 4096, time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAuthenticationRejectionPreservesCodeAndValidatesFrame(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		client, peer := net.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- handshakePeer(peer, fixtureAuthData(), messengertest.PeerConfig{BadSignature: malformed, ServerFlags: 1})
		}()
		_, err := testHandshake(context.Background(), client, ceph.Address{Type: 2}, 1, 0, fixtureAuthData(), SecureMode, 4096, time.Second)
		var rejected *ceph.AuthenticationError
		if err == nil || errors.As(err, &rejected) == malformed {
			t.Fatal("rejection or malformed frame misclassified", err)
		}
		if !malformed && (rejected.Method != 2 || rejected.Code != -13) {
			t.Fatal(rejected)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestHandshakeRejectsUnsupportedSessionFlags(t *testing.T) {
	for _, flags := range []uint64{0, 3} {
		client, server := net.Pipe()
		done := make(chan error, 1)
		auth := fixtureAuthData()
		go func() { done <- handshakePeer(server, auth, messengertest.PeerConfig{Mode: 2, ServerFlags: flags}) }()
		peerTransport, err := testHandshake(context.Background(), client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, auth, SecureMode, 4096, time.Second)
		if peerTransport != nil {
			_ = peerTransport.Conn.Close()
		}
		if err := <-done; err != nil {
			peertest.Check(t, err)
		}
		if !errors.Is(err, ErrSessionPolicy) {
			t.Fatalf("unimplemented session flags %#x were not rejected: %v", flags, err)
		}
	}
}

func TestHandshakeValidatesServerAddressIdentity(t *testing.T) {
	target := ceph.Address{Type: 2, Nonce: 1234, Endpoint: netip.MustParseAddrPort("[2001:db8::1]:3300"), FlowInfo: 17, ScopeID: 8}
	for _, tc := range []struct {
		name      string
		addresses func(ceph.Address) []ceph.Address
		accepted  bool
	}{
		{"missing", func(ceph.Address) []ceph.Address { return nil }, false},
		{"IP", func(a ceph.Address) []ceph.Address {
			a.Endpoint = netip.MustParseAddrPort("[2001:db8::2]:3300")
			return []ceph.Address{a}
		}, false},
		{"port", func(a ceph.Address) []ceph.Address {
			a.Endpoint = netip.AddrPortFrom(a.Endpoint.Addr(), 3301)
			return []ceph.Address{a}
		}, false},
		{"type", func(a ceph.Address) []ceph.Address { a.Type = 1; return []ceph.Address{a} }, false},
		{"nonce", func(a ceph.Address) []ceph.Address { a.Nonce++; return []ceph.Address{a} }, false},
		{"flow", func(a ceph.Address) []ceph.Address { a.FlowInfo++; return []ceph.Address{a} }, false},
		{"scope", func(a ceph.Address) []ceph.Address { a.ScopeID++; return []ceph.Address{a} }, false},
		{"target among other addresses", func(a ceph.Address) []ceph.Address { other := a; other.Nonce++; return []ceph.Address{other, a} }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, peer := net.Pipe()
			done := make(chan error, 1)
			auth := fixtureAuthData()
			go func() {
				done <- handshakePeer(peer, auth, messengertest.PeerConfig{Mode: 2, ServerFlags: 1, ServerAddresses: tc.addresses})
			}()
			peerTransport, err := testHandshake(context.Background(), client, target, 1, 0, auth, SecureMode, 4096, time.Second)
			if peerTransport != nil {
				_ = peerTransport.Conn.Close()
			}
			if err := <-done; err != nil {
				peertest.Check(t, err)
			}
			if tc.accepted {
				if err != nil {
					t.Fatal("matching target was rejected", err)
				}
			} else if !errors.Is(err, transport.ErrAuthentication) {
				t.Fatal("unexpected server address was accepted or misclassified", err)
			}
		})
	}
}
