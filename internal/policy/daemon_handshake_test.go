package policy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestHandshakeDaemonPresentsTheDaemonIdentity checks that a daemon
// identification sends the caller's entity type in HELLO and its address
// vector, numeric name and feature masks in CLIENT_IDENT, unchanged.
func TestHandshakeDaemonPresentsTheDaemonIdentity(t *testing.T) {
	self := DaemonIdentity{
		EntityType: 2,
		ID:         ^uint64(0),
		Addresses: []ceph.Address{
			{Type: 2, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")},
			{Type: 1, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:6801")},
		},
		Supported: MDSMonFeatures,
		Required:  MDSMonRequiredFeatures,
	}
	client, server := net.Pipe()
	a := fixtureAuthData()
	peerDone := make(chan error, 1)
	go func() {
		peerDone <- handshakePeer(server, a, messengertest.PeerConfig{
			Mode: 2, ServerFlags: 1, ServerSupported: MDSMonFeatures,
			ClientHello: func(p []byte) error {
				if len(p) == 0 || p[0] != 2 {
					return fmt.Errorf("HELLO entity type %v, want MDS", p)
				}
				return nil
			},
			ClientIdent: func(p []byte) error {
				d := wire.NewDecoder(p)
				addresses := codec.DecodeAddresses(d)
				codec.DecodeAddress(d)
				name := d.U64()
				d.U64()
				supported, required := d.U64(), d.U64()
				flags := d.U64()
				if err := d.Err(); err != nil {
					return err
				}
				if !slices.Equal(addresses, self.Addresses) || name != self.ID || supported != self.Supported || required != self.Required || flags != sessionFlagLossy {
					return fmt.Errorf("CLIENT_IDENT %v %#x %#x/%#x flags %d", addresses, name, supported, required, flags)
				}
				return nil
			},
		})
	}()
	tr, err := HandshakeDaemon(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")},
		Role:    1,
		Auth:    a,
		Mode:    messenger.SecureMode,
		Limit:   4096,
		Timeout: time.Second}, self)
	if err != nil {
		t.Fatal(err, <-peerDone)
	}
	if tr.Features != MDSMonFeatures {
		t.Errorf("negotiated %#x", tr.Features)
	}
	defer cleanuptest.Close(tr.Conn)
	if err := framelink.Writer(tr).Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal(err)
	}
	if err := <-peerDone; err != nil {
		t.Fatal(err)
	}
}

// TestHandshakeDaemonRefusesAnIncompleteIdentityOrAMissingRequirement
// checks the local refusals and that a peer lacking a feature the daemon
// requires is refused after SERVER_IDENT.
func TestHandshakeDaemonRefusesAnIncompleteIdentityOrAMissingRequirement(t *testing.T) {
	good := DaemonIdentity{EntityType: 2, Addresses: []ceph.Address{{Type: 2, Nonce: 1}}, Supported: MDSMonFeatures, Required: MDSMonRequiredFeatures}
	for name, mutate := range map[string]func(*DaemonIdentity){
		"no entity type":        func(d *DaemonIdentity) { d.EntityType = 0 },
		"no address":            func(d *DaemonIdentity) { d.Addresses = nil },
		"base requirement lost": func(d *DaemonIdentity) { d.Required = 1 << 9 },
		"requires unsupported":  func(d *DaemonIdentity) { d.Supported = Features },
	} {
		self := good
		mutate(&self)
		client, server := net.Pipe()
		if _, err := HandshakeDaemon(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
			Role:    1,
			Auth:    fixtureAuthData(),
			Mode:    messenger.SecureMode,
			Limit:   4096,
			Timeout: time.Second}, self); err == nil || err.Error() != "ceph messenger: invalid daemon identity" {
			t.Errorf("%s: expected invalid daemon identity, got %v", name, err)
		}
		_ = server.Close()
	}
	client, server := net.Pipe()
	a := fixtureAuthData()
	peerDone := make(chan error, 1)
	// A MON without MDSENC (29) cannot send the MDS map form the role reads.
	go func() {
		peerDone <- handshakePeer(server, a, messengertest.PeerConfig{Mode: 2, ServerFlags: 1, ServerSupported: MDSMonFeatures &^ (1 << 29)})
	}()
	_, err := HandshakeDaemon(context.Background(), client, DialOptions{Target: ceph.Address{Type: 2},
		Role:    1,
		Auth:    a,
		Mode:    messenger.SecureMode,
		Limit:   4096,
		Timeout: time.Second}, good)
	if !errors.Is(err, ceph.ErrFeatures) {
		t.Fatalf("missing MDSENC: %v", err)
	}
	if err := <-peerDone; err != nil {
		t.Logf("worker exited with %v", err)
	}
}
