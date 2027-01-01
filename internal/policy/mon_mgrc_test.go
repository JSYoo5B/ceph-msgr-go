package policy

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// TestMonMgrcIdentifiesStatefullyAndAdmitsOnlyALossyAnswer runs the
// mon-mgrc connector against this repository's acceptor as a MGR: the MON
// presents the MON-to-MGR authorizer under HELLO type MON, CLIENT_IDENT
// carries its rank, flags 0, a nonzero cookie and MonMgrcFeatures, and only
// a LOSSY SERVER_IDENT is admitted.
func TestMonMgrcIdentifiesStatefullyAndAdmitsOnlyALossyAnswer(t *testing.T) {
	mgrSecret := messengertest.Key(t, cephx.AES256K, 0x51)
	for _, lossy := range []bool{true, false} {
		client, server := messengertest.TCPPair(t)
		target := ceph.Address{Type: 2, Nonce: 9, Endpoint: server.LocalAddr().(*net.TCPAddr).AddrPort()}
		policy := messenger.AcceptPolicy{
			Self: uint8(ceph.EntityTypeMgr), ServerID: 4100, Addresses: []ceph.Address{target},
			Peers:          map[uint8]messenger.AcceptPeerFeatures{1: {Supported: MgrClientPeerFeatures, Required: messenger.RequiredFeatures | 1 | 1<<9}},
			Mode:           messenger.SecureMode,
			Verifier:       ServiceVerifier(ceph.EntityTypeMgr, func(id uint64) (cephx.Key, bool) { return mgrSecret, id == 12 }),
			HandshakeLimit: 1 << 16, MessageLimit: 1 << 20, GlobalSeq: func() uint64 { return 1 },
			Authorize: func(context.Context, messenger.AcceptedPeer) error { return nil },
			CheckIdentity: func(p messenger.AcceptedPeer) error {
				if PeerTicket(p.Auth).EntityType != uint32(ceph.EntityTypeMon) || PeerTicket(p.Auth).EntityID != "" || PeerTicket(p.Auth).GlobalID != 0 {
					return messenger.ErrPeerIdentity
				}
				return nil
			},
		}
		var lossless *messenger.Lossless
		if !lossy {
			// A stateful (lossless) MGR answer: flags 0 and a server cookie.
			var err error
			lossless, err = messenger.NewLossless(messenger.LosslessConfig{Self: 0x10, PeerType: 1, Addresses: []ceph.Address{target}, Supported: MgrClientPeerFeatures,
				Required: messenger.RequiredFeatures, Mode: messenger.SecureMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 20, Policy: messenger.StatefulServer})
			if err != nil {
				t.Fatal(err)
			}
			defer lossless.Close()
			policy.Lossless = []*messenger.Lossless{lossless}
		}
		done := make(chan acceptResult, 1)
		go func() {
			policy.Timeout = 3 * time.Second
			tr, peer, err := messenger.Accept(context.Background(), server, policy)
			done <- acceptResult{tr, peer, err}
		}()
		authorizer, err := cephx.NewMonMgrAuthorizer(12, mgrSecret, cephx.AuthorizerTicket{Caps: "allow *", TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		instance, err := messenger.NewInstance()
		if err != nil {
			t.Fatal(err)
		}
		tr, err := HandshakeMonMgrc(context.Background(), client, DialOptions{Target: target,
			Instance: instance,
			PeerID:   PeerID(4100),
			Auth:     MonRoleAuth(authorizer, 2),
			Mode:     messenger.SecureMode,
			Limit:    1 << 20,
			Timeout:  3 * time.Second})
		result := <-done
		if !lossy {
			if !errors.Is(err, messenger.ErrSessionPolicy) {
				t.Fatalf("stateful MGR answer admitted: %v", err)
			}
			continue
		}
		if err != nil || result.err != nil {
			t.Fatalf("mon-mgrc: %v / %v", err, result.err)
		}
		p := result.peer
		if p.PeerID != 2 || p.PeerFlags != 0 || p.PeerCookie == 0 || p.PeerSupported != MonMgrcFeatures || PeerTicket(p.Auth).Caps != "allow *" {
			t.Fatalf("CLIENT_IDENT %+v", p)
		}
		if tr.Features != MonMgrcFeatures&MgrClientPeerFeatures {
			t.Fatalf("features %#x", tr.Features)
		}
		_ = tr.Conn.Close()
		_ = result.transport.Conn.Close()
	}
}
