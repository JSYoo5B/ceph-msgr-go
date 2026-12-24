package messenger

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// The stateful_server policy (StatefulServer), which an MDS gives
// its CLIENT peers, between two Go endpoints of the MON-role harness: the
// server side never connects, keeps its queue in standby until the peer
// returns, and resets the session (resetcheck) when the peer restarted.

func serverOnly(c *LosslessConfig) { c.Policy, c.Dial = StatefulServer, nil }

// standbyOf blocks until l is not ready, taking the change channel before
// each look so that no transition is missed.
func standbyOf(t *testing.T, l *Link) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		changed := l.Changed()
		if !l.State().Ready {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal("link still ready")
		}
	}
}

//spec:unit MDS daemon peer and client sessions
func TestLosslessServerOnlyWaitsForThePeerToResume(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x61)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, serverOnly)
	la := a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, lb, ping(1))
	if m := next(t, la); m.Message.Front[0] != 1 {
		t.Fatalf("delivered %+v", m)
	}
	// The server side breaks with nothing queued, then queues a message:
	// it stays in standby (no Dial is configured, so a dial attempt would
	// fail the test by panicking) until the peer resumes.
	lb.Break()
	standbyOf(t, lb)
	o, err := lb.Send(context.Background(), 1, ping(2))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if s := lb.State(); s.Ready || s.Queued != 1 || s.Closed {
		t.Fatalf("server side left standby %+v", s)
	}
	if state, _ := o.State(); state != SendQueued {
		t.Fatalf("queued message state %v", state)
	}
	// The peer resumes on its next send; the queued message follows.
	standbyOf(t, la)
	sendAcked(t, la, ping(3))
	if m := next(t, lb); m.Generation != 1 || m.Message.Front[0] != 3 {
		t.Fatalf("resumed delivery %+v", m)
	}
	if m := next(t, la); m.Generation != 1 || m.Message.Front[0] != 2 {
		t.Fatalf("queued delivery %+v", m)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := o.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if s := lb.State(); s.Resumes != 1 || s.Resets != 0 || s.Identity.Generation != 1 {
		t.Fatalf("server state %+v", s)
	}
	// A restarted peer (a new client cookie) resets the session: what the
	// server queued for the previous instance is discarded, and a new
	// generation begins.
	la.Break()
	standbyOf(t, lb)
	stale, err := lb.Send(context.Background(), 1, ping(4))
	if err != nil {
		t.Fatal(err)
	}
	a.restart()
	// The restarted peer's global sequence is above the session's, as a
	// peer whose global sequence survived its restart would present.
	a.registry().instance.globalSeq.Store(lb.State().Identity.PeerGlobalSeq + 1000)
	la = a.dial(t, b)
	if err := stale.Result(ctx); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrPeerReset) {
		t.Fatalf("message for the previous instance: %v", err)
	}
	// The identity of the new generation is published when b installs the
	// session after writing SERVER_IDENT, which a's Dial may return before.
	id := linkUntil(t, lb, func(s LinkState) bool { return s.Ready || s.Closed }).Identity
	if id.Generation != 2 || !id.PeerRestarted {
		t.Fatalf("identity after restart %+v", id)
	}
	if _, err := lb.Send(context.Background(), 1, ping(5)); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("send for the previous generation: %v", err)
	}
	sendAcked(t, lb, ping(6))
	if m := next(t, la); m.Message.Front[0] != 6 {
		t.Fatalf("delivered %+v", m)
	}
}

//spec:unit MDS daemon peer and client sessions
func TestLosslessServerOnlyDecisions(t *testing.T) {
	low := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}
	high := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")}
	config := LosslessConfig{Self: 2, PeerType: 8, Addresses: []ceph.Address{low}, Supported: testFeatures,
		Required: RequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Policy: StatefulServer}
	// Validation: a server-only registry neither dials nor drops the reset
	// check, and has one decoder.
	for name, edit := range map[string]func(*LosslessConfig){
		"dial": func(c *LosslessConfig) {
			c.Dial = func(context.Context, ceph.Address) (net.Conn, error) { return nil, nil }
		},
		"unknown policy": func(c *LosslessConfig) { c.Policy = 255 },
		"decoders": func(c *LosslessConfig) {
			c.Decode = func(message.Message) (any, error) { return nil, nil }
			c.DecodeSession = func(*Link, LinkIdentity, message.Message) (any, error) { return nil, nil }
		},
	} {
		c := config
		edit(&c)
		if _, err := NewLossless(c); err == nil {
			t.Errorf("%s: invalid server-only configuration admitted", name)
		}
	}
	for _, server := range []bool{false, true} {
		c := config
		if !server {
			c.Policy, c.Dial, c.Authenticator = PeerReuse, noDial, noAuthenticator
		}
		r, err := NewLossless(c)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		if server {
			if l, err := r.Dial(context.Background(), []ceph.Address{high}, nil); l != nil || err == nil {
				t.Errorf("server-only Dial %v", err)
			}
		}
		ticket := cephx.PeerTicket{EntityType: 8, EntityID: "a", GlobalID: 70}
		link := func(state linkState) *Link {
			r.mu.Lock()
			l := r.newLinkLocked([]ceph.Address{high})
			r.mu.Unlock()
			l.mu.Lock()
			l.state, l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = state, 1, 2, 1, 5
			l.identity.Generation, l.identity.Auth, l.established = 1, ticketAuth(ticket), true
			l.mu.Unlock()
			return l
		}
		// A reconnect with an equal connect sequence from a peer whose msgr2
		// address is greater: a peer-to-peer endpoint answers WAIT, a server
		// resumes (native handle_reconnect tests policy.server).
		l := link(linkReady)
		claim, answer, err := r.reconnect(reconnectRequest{addresses: []ceph.Address{high}, clientCookie: 1, serverCookie: 2, globalSeq: 6, connectSeq: 1}, ticketAuth(ticket))
		if err != nil || (claim == nil) != !server || (!server && answer.tag != transport.Wait) {
			t.Errorf("server %v: equal connect sequence answered %+v %+v %v", server, claim, answer, err)
		}
		if claim != nil {
			claim.abort(nil)
		}
		l.Close()
		// A connection race while this side is connecting: a peer-to-peer
		// endpoint whose address is smaller answers WAIT, a server takes the
		// incoming connection.
		l = link(linkConnecting)
		l.mu.Lock()
		l.clientCookie = 0
		l.mu.Unlock()
		claim, answer, err = r.clientIdent(AcceptedPeer{Addresses: []ceph.Address{high}, Auth: ticketAuth(ticket), PeerCookie: 3, PeerGlobalSeq: 6}, 0, 0)
		if err != nil || (claim == nil) != !server || (!server && answer.tag != transport.Wait) {
			t.Errorf("server %v: connection race answered %+v %+v %v", server, claim, answer, err)
		}
		if claim != nil {
			claim.abort(nil)
		}
		l.Close()
	}
}

//spec:unit MDS daemon peer and client sessions
func TestLosslessSameEntityAndMarkDown(t *testing.T) {
	high := ceph.Address{Type: 0, Nonce: 77, Endpoint: netip.MustParseAddrPort("192.0.2.9:0")}
	other := high
	other.Nonce = 78
	r, err := NewLossless(LosslessConfig{Self: 2, PeerType: 8, Addresses: []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}},
		Supported: testFeatures, Required: RequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16,
		Policy: BoundServer})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ticket := cephx.PeerTicket{EntityType: 8, EntityID: "a", GlobalID: 70}
	r.mu.Lock()
	l := r.newLinkLocked([]ceph.Address{high})
	r.mu.Unlock()
	o := &Outbound{link: l, done: make(chan struct{}), generation: 1}
	l.mu.Lock()
	l.state, l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = linkStandby, 1, 2, 1, 5
	l.identity.Generation, l.identity.Auth, l.established, l.queue = 1, ticketAuth(ticket), true, []*Outbound{o}
	l.mu.Unlock()
	// Two clients presenting TYPE_ANY address vectors that differ only in
	// the nonce are two sessions.
	if !r.Live([]ceph.Address{high}) || r.Live([]ceph.Address{other}) {
		t.Fatal("client address vectors share a session")
	}
	// Another entity presenting the session's address vector is refused
	// before any state changes, by CLIENT_IDENT and by SESSION_RECONNECT.
	intruder := cephx.PeerTicket{EntityType: 8, EntityID: "b", GlobalID: 71}
	if claim, _, err := r.clientIdent(AcceptedPeer{Addresses: []ceph.Address{high}, Auth: ticketAuth(intruder), PeerCookie: 9, PeerGlobalSeq: 6}, 0, 0); claim != nil || !errors.Is(err, ErrPeerIdentity) {
		t.Fatalf("other entity's identification %+v %v", claim, err)
	}
	if claim, _, err := r.reconnect(reconnectRequest{addresses: []ceph.Address{high}, clientCookie: 1, serverCookie: 2, globalSeq: 6, connectSeq: 2}, ticketAuth(intruder)); claim != nil || !errors.Is(err, ErrPeerIdentity) {
		t.Fatalf("other entity's reconnect %+v %v", claim, err)
	}
	if s := l.State(); s.Queued != 1 || s.Resets != 0 || s.Closed {
		t.Fatalf("refused connection changed the session %+v", s)
	}
	// The same entity resumes.
	claim, _, err := r.reconnect(reconnectRequest{addresses: []ceph.Address{high}, clientCookie: 1, serverCookie: 2, globalSeq: 6, connectSeq: 2}, ticketAuth(ticket))
	if err != nil || claim == nil {
		t.Fatalf("same entity's reconnect %+v %v", claim, err)
	}
	claim.abort(nil)
	// MarkDown discards the session's queue with the cause given.
	cause := errors.New("marked down")
	if !r.MarkDown([]ceph.Address{high}, cause) || r.Live([]ceph.Address{high}) || r.MarkDown([]ceph.Address{high}, cause) {
		t.Fatal("mark down")
	}
	if state, err := o.State(); state != SendNotSent || !errors.Is(err, cause) {
		t.Fatalf("queued message after mark down %v %v", state, err)
	}
}

//spec:unit MDS daemon peer and client sessions
func TestLosslessNameOfAndSessionDecoder(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x62)
	name := uint64(5)
	var seen []LinkIdentity
	a := newMonEndpoint(t, 0, key, func(c *LosslessConfig) { c.NameOf = func() (uint64, uint64) { return name, 0 } })
	b := newMonEndpoint(t, 1, key, func(c *LosslessConfig) {
		c.DecodeSession = func(_ *Link, id LinkIdentity, m message.Message) (any, error) {
			seen = append(seen, id)
			if m.Front[0] == 0xff {
				return nil, errors.New("refused")
			}
			return id.Features, nil
		}
	})
	la := a.dial(t, b)
	lb := b.published(t)
	if id := lb.Identity(); id.PeerID != 5 {
		t.Fatalf("CLIENT_IDENT name %d, want NameOf's", id.PeerID)
	}
	sendAcked(t, la, ping(1))
	m := next(t, lb)
	if m.Decoded != testPeerFeatures || m.Identity.Generation != 1 || ticketOf(m.Identity.Auth).EntityType != uint32(ceph.EntityTypeMon) || len(seen) != 1 || seen[0].Features != testPeerFeatures {
		t.Fatalf("session decoder %+v %+v", m, seen)
	}
	if _, err := la.Send(context.Background(), 1, ping(0xff)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lb.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("refused message did not end the link")
	}
	if !errors.Is(lb.Err(), ErrLinkMessageRefused) || lb.State().InSeq != 1 {
		t.Fatalf("refusal %v, in_seq %d", lb.Err(), lb.State().InSeq)
	}
}

// TestMDSClientResetFrames checks the stateful acceptor's answer to the
// authenticated client's reconnect against the shared native reset vectors.
// A changed client cookie requires a full reset. A matching cookie before
// the server cookie was established requires a partial reset.
//
//spec:vector MDS daemon peer and client sessions
func TestMDSClientResetFrames(t *testing.T) {
	frames := monRoleNativeFrames(t)
	for _, tc := range []struct {
		name           string
		client, server uint64
	}{{"reset_full", 3, 2}, {"reset_partial", 1, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewLossless(LosslessConfig{Self: uint8(ceph.EntityTypeMDS), PeerType: uint8(ceph.EntityTypeClient), Policy: BoundServer, Addresses: []ceph.Address{lowAddress}, Supported: testFeatures, Required: RequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(r.Close)
			auth := ticketAuth(cephx.PeerTicket{EntityType: 8, EntityID: "a", GlobalID: 70})
			l := decisionLink(r, linkStandby)
			l.identity.Auth, l.serverCookie = auth, tc.server
			claim, answer, err := r.reconnect(reconnectRequest{addresses: []ceph.Address{highAddress}, clientCookie: tc.client, serverCookie: 2, globalSeq: 6, connectSeq: 2}, auth)
			if err != nil || claim != nil || answer.tag != transport.SessionReset {
				t.Fatalf("unexpected reconnect answer %+v: %v", answer, err)
			}
			var b bytes.Buffer
			if err := transport.NewWriter(&b, 1<<16).Write(transport.Frame{Tag: answer.tag, Segments: [][]byte{answer.payload}}); err != nil {
				t.Fatal(err)
			}
			if hex.EncodeToString(b.Bytes()) != frames[tc.name] {
				t.Fatalf("reset frame %x", b.Bytes())
			}
		})
	}
}
