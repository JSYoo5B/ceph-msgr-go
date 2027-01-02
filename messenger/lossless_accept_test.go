package messenger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The first session's admission ends where the session is installed, so a
// claim arriving next cannot take the admission over.
func TestInstallationEndsAdmission(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x73)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	r := a.registry()
	r.mu.Lock()
	l := r.newLinkLocked([]ceph.Address{b.addr})
	l.attempt, l.admitting = 1, true
	r.mu.Unlock()
	if err := l.connect(context.Background(), 1, nil); err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	cookie, seq := l.clientCookie, l.peerGlobalSeq
	l.mu.Unlock()
	c, _, err := r.clientIdent(AcceptedPeer{Addresses: []ceph.Address{b.addr}, PeerCookie: cookie, PeerGlobalSeq: seq + 1}, 7, 1)
	if err != nil || c == nil {
		t.Fatal("claim", err)
	}
	if c.admits {
		t.Error("the claim took over the admission of an installed session")
	}
	c.abort()
	if s := l.State(); s.Closed {
		t.Fatalf("the failed claim closed the installed link: %v", s.Err)
	}
}

// A peer that continues after IDENT_MISSING_FEATURES is no longer refused.
func TestAcceptForgetsARefusalThePeerCorrected(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, CRCMode)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.policy.Authorize = func(ctx context.Context, _ AcceptedPeer) error { cancel(); <-ctx.Done(); return nil }
	client, server := messengertest.TCPPair(t)
	defer func() { _ = client.Close() }()
	done := make(chan error, 1)
	go func() { _, _, err := Accept(ctx, server, f.policy); done <- err }()
	channel, reply, err := f.osdPeer(client, CRCMode, osdIdent{id: 3, supported: ^uint64(1 << 21)})
	if err != nil || reply.Tag != transport.IdentMissingFeatures {
		t.Fatal(reply.Tag, err)
	}
	ident := clientIdentification{addresses: []ceph.Address{highAddress}, target: f.address, name: 3, globalSeq: 12, supported: ^uint64(0), required: RequiredFeatures, flags: sessionFlagLossy}
	if err := channel.write(transport.ClientIdent, ident.payload()); err != nil {
		t.Fatal(err)
	}
	acceptRefusal(t, acceptResult{err: <-done}, AcceptIdentification, false, context.Canceled)
}

// The handshake timeout ends the context of Authorize, which is a failure
// and not the hook's refusal.
func TestAcceptTimeoutEndsAuthorize(t *testing.T) {
	f := newAcceptFixture(t, cephx.AES, CRCMode)
	hook := make(chan error, 1)
	f.policy.Timeout = 2 * time.Second
	f.policy.Authorize = func(ctx context.Context, _ AcceptedPeer) error {
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Second):
		}
		hook <- ctx.Err()
		return ctx.Err()
	}
	client, server := messengertest.TCPPair(t)
	defer func() { _ = client.Close() }()
	done := make(chan error, 1)
	go func() { _, _, err := Accept(context.Background(), server, f.policy); done <- err }()
	_, _, _ = f.osdPeer(client, CRCMode, osdIdent{id: 3})
	err := <-done
	select {
	case hookErr := <-hook:
		if !errors.Is(hookErr, context.DeadlineExceeded) {
			t.Errorf("Authorize context after the timeout: %v", hookErr)
		}
	default:
		t.Fatalf("Authorize was never reached: %v", err)
	}
	acceptRefusal(t, acceptResult{err: err}, AcceptAuthorization, false, context.DeadlineExceeded)
}

// A restarted peer is reported by the first session established with it,
// whether it repeats CLIENT_IDENT or continues with SESSION_RECONNECT after
// a SERVER_IDENT whose write failed here, and by no later one.
func TestPeerRestartSurvivesAnUnfinishedIdentification(t *testing.T) {
	restarted := AcceptedPeer{Addresses: []ceph.Address{highAddress}, PeerID: 60, PeerCookie: 3, PeerGlobalSeq: 6, Features: testPeerFeatures}
	for _, c := range []struct {
		name string
		next func(*testing.T, *Lossless, *Link) *linkClaim
	}{
		{"identification", func(t *testing.T, r *Lossless, _ *Link) *linkClaim {
			again := restarted
			again.PeerGlobalSeq = 7
			claim, _, err := r.clientIdent(again, 7, 1)
			if err != nil {
				t.Fatal(err)
			}
			return claim
		}},
		{"reconnect", func(t *testing.T, r *Lossless, l *Link) *linkClaim {
			claim, answer, err := r.reconnect(reconnectRequest{addresses: restarted.Addresses, clientCookie: 3, serverCookie: l.State().ServerCookie, globalSeq: 7, connectSeq: 1}, PeerAuth{})
			if claim == nil {
				t.Fatalf("answered %d %v", answer.tag, err)
			}
			return claim
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := decisionRegistry(t, StatefulServer)
			l := decisionLink(r, linkStandby)
			first, _, err := r.clientIdent(restarted, 7, 1)
			if err != nil || first == nil {
				t.Fatal(err)
			}
			first.abort()
			if !c.next(t, r, l).complete(idleTransport(t)) {
				t.Fatal("claim not completed")
			}
			if id := l.Identity(); id.Generation != 2 || !id.PeerRestarted || id.PeerID != 60 || id.Features != testPeerFeatures {
				t.Errorf("identity after the restart %+v", id)
			}
			// The same instance identifies again: a new generation without
			// a restart.
			again := restarted
			again.PeerGlobalSeq = 8
			claim, _, err := r.clientIdent(again, 7, 1)
			if err != nil || claim == nil || !claim.complete(idleTransport(t)) {
				t.Fatal("second identification", err)
			}
			if id := l.Identity(); id.Generation != 3 || id.PeerRestarted {
				t.Errorf("identity of the following session %+v", id)
			}
		})
	}
}

// Refused reports what this side decided about the peer, not a registry
// that closed.
func TestAcceptErrorClassifiesRegistryAnswers(t *testing.T) {
	r := decisionRegistry(t, BoundServer)
	decisionLink(r, linkStandby).identity.Auth = PeerAuth{GlobalID: 1}
	a := &acceptor{policy: AcceptPolicy{Lossless: []*Lossless{r}, CheckIdentity: func(AcceptedPeer) error { return nil }}}
	a.peer.PeerType, a.peer.Auth = 1, PeerAuth{GlobalID: 2}
	rc := reconnectRequest{addresses: []ceph.Address{highAddress}, clientCookie: 1, serverCookie: 2, globalSeq: 6, connectSeq: 2}

	if _, err := a.reconnectLossless(wire.NewDecoder(rc.payload())); !errors.Is(err, ErrPeerIdentity) || !a.refused {
		t.Errorf("another entity's reconnect: refused %v, %v", a.refused, err)
	}
	key := messengertest.Key(t, cephx.AES256K, 0x75)
	e, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	b.registry().Close()
	if _, err := e.registry().Dial(context.Background(), []ceph.Address{b.addr}, nil); err == nil {
		t.Fatal("dialed a closed registry")
	}
	acceptRefusal(t, acceptResult{err: <-b.refused}, AcceptIdentification, false, ErrClosed)
}
