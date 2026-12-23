package messenger

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"net/netip"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// The lossless_peer policy (PeerNoReset), which OSD cluster
// sessions use, between two Go endpoints of the MON-role harness: what
// differs from lossless_peer_reuse is the answer to a reconnect with a
// different client cookie (a partial reset) and a restarted peer that keeps
// the existing session's messages.

//spec:unit OSD daemon peering and replication messages
func TestLosslessNoResetCheckDecisions(t *testing.T) {
	low := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}
	high := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:6800")}
	for _, noReset := range []bool{false, true} {
		reg := func() *Lossless {
			r, err := NewLossless(LosslessConfig{Self: 4, PeerType: 4, Addresses: []ceph.Address{low}, Supported: testPeerFeatures,
				Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Policy: map[bool]LosslessPolicy{true: PeerNoReset}[noReset], Dial: noDial, Authenticator: noAuthenticator})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(r.Close)
			return r
		}
		link := func(r *Lossless, state linkState, pgs uint64) (*Link, *Outbound) {
			r.mu.Lock()
			l := r.newLinkLocked([]ceph.Address{high})
			r.mu.Unlock()
			o := &Outbound{link: l, done: make(chan struct{}), generation: 1}
			l.mu.Lock()
			l.state, l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = state, 1, 2, 1, pgs
			l.identity.Generation, l.established, l.queue = 1, true, []*Outbound{o}
			l.mu.Unlock()
			return l, o
		}
		// A reconnect presenting another client cookie.
		r := reg()
		link(r, linkReady, 5)
		_, answer, err := r.reconnect(reconnectRequest{addresses: []ceph.Address{high}, clientCookie: 3, globalSeq: 6, connectSeq: 2}, PeerAuth{})
		want := []byte{1}
		if noReset {
			want = []byte{0}
		}
		if err != nil || answer.tag != transport.SessionReset || string(answer.payload) != string(want) {
			t.Errorf("noReset %v: reconnect with another cookie answered %+v %v", noReset, answer, err)
		}
		// A restarted peer (new client cookie, higher global sequence): the
		// session is continued; resetcheck discards its queue, lossless_peer
		// keeps it.
		r = reg()
		l, o := link(r, linkReady, 5)
		claim, _, err := r.clientIdent(AcceptedPeer{Addresses: []ceph.Address{high}, PeerCookie: 3, PeerGlobalSeq: 6}, 0, 0)
		if err != nil || claim == nil || !claim.link.identity.PeerRestarted || claim.fresh {
			t.Fatalf("noReset %v: restarted peer claim %+v %v", noReset, claim, err)
		}
		l.mu.Lock()
		kept, resets := len(l.queue) == 1 && l.queue[0] == o, l.resets
		l.mu.Unlock()
		if kept != noReset || signaledDone(o.done) == noReset || (resets == 0) != noReset {
			t.Errorf("noReset %v: restarted peer kept the queue %v (resets %d)", noReset, kept, resets)
		}
		// A restarted peer whose global sequence is below the existing one,
		// while this side is not READY or STANDBY: native stops the existing
		// connection under either policy, discarding its queue.
		r = reg()
		l, o = link(r, linkConnecting, 7)
		claim, _, err = r.clientIdent(AcceptedPeer{Addresses: []ceph.Address{high}, PeerCookie: 3, PeerGlobalSeq: 6}, 0, 0)
		if err != nil || claim == nil || !claim.link.identity.PeerRestarted {
			t.Fatalf("noReset %v: clearly restarted peer claim %+v %v", noReset, claim, err)
		}
		if !signaledDone(o.done) || l.resets != 1 {
			t.Errorf("noReset %v: clearly restarted peer kept the queue (resets %d)", noReset, l.resets)
		}
	}
}

// osdPeerPair is two harness endpoints under lossless_peer; b's dials fail
// while down is set, so its queued messages wait for a's next CLIENT_IDENT.
func osdPeerPair(t *testing.T, seed byte) (a, b *monEndpoint, down *atomic.Bool) {
	key := messengertest.Key(t, cephx.AES256K, seed)
	down = new(atomic.Bool)
	a = newMonEndpoint(t, 0, key, func(c *LosslessConfig) { c.Policy = PeerNoReset })
	b = newMonEndpoint(t, 1, key, func(c *LosslessConfig) {
		c.Policy = PeerNoReset
		dial := c.Dial
		c.Dial = func(ctx context.Context, address ceph.Address) (net.Conn, error) {
			if down.Load() {
				return nil, errors.New("peer down")
			}
			return dial(ctx, address)
		}
	})
	return a, b, down
}

// linkUntil blocks until l's state satisfies done and returns that state.
// The change channel is taken before each look so that no transition is
// missed.
func linkUntil(t *testing.T, l *Link, done func(LinkState) bool) LinkState {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		changed := l.Changed()
		if s := l.State(); done(s) {
			return s
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("link state unchanged: %+v", l.State())
		}
	}
}

// notReady blocks until l has seen its transport fail.
func notReady(t *testing.T, l *Link) {
	t.Helper()
	linkUntil(t, l, func(s LinkState) bool { return !s.Ready })
}

//spec:unit OSD daemon peering and replication messages
func TestLosslessPeerRestartCarriesQueuedMessages(t *testing.T) {
	a, b, down := osdPeerPair(t, 0x51)
	a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, lb, ping(1))
	down.Store(true)
	a.restart()
	notReady(t, lb)
	carried, err := lb.Send(context.Background(), 1, ping(2))
	if err != nil {
		t.Fatal(err)
	}
	// The restarted peer's global sequence is above the session's, as a
	// peer whose global sequence survived its restart would present.
	a.registry().instance.globalSeq.Store(lb.State().Identity.PeerGlobalSeq + 1000)
	la := a.dial(t, b)
	if m := next(t, la); m.Generation != 1 || m.Message.Front[0] != 2 {
		t.Fatalf("carried message %+v", m)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := carried.Result(ctx); err != nil {
		t.Fatal("carried outcome", err)
	}
	id := lb.Identity()
	written, more := carried.WrittenIn()
	if id.Generation != 2 || !id.PeerRestarted || carried.Generation() != 1 || carried.AcknowledgedIn() != 2 || !slices.Equal(written, []uint64{2}) || more != 0 {
		t.Fatalf("after the restart: identity %+v, written %v acknowledged %d", id, written, carried.AcknowledgedIn())
	}
	if s := lb.State(); s.Resets != 0 {
		t.Fatalf("a lossless_peer restart reset the session %+v", s)
	}
	select {
	case l := <-b.links:
		t.Fatalf("the restarted peer published a new link %p", l)
	default:
	}
	// A later transport break resumes generation 2.
	la.Break()
	sendAcked(t, la, ping(3))
	if m := next(t, lb); m.Generation != 2 || m.Message.Front[0] != 3 {
		t.Fatalf("after the resumption %+v", m)
	}
}

// With the restarted peer's global sequence below the session's (a fresh
// process), the session this side is reconnecting is dropped: the queued
// message finishes as not sent and the session begins a new generation.
//
//spec:unit OSD daemon peering and replication messages
func TestLosslessPeerClearlyRestartedDropsTheQueue(t *testing.T) {
	a, b, down := osdPeerPair(t, 0x52)
	a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, lb, ping(1))
	down.Store(true)
	a.restart()
	notReady(t, lb)
	dropped, err := lb.Send(context.Background(), 1, ping(2))
	if err != nil {
		t.Fatal(err)
	}
	a.registry().instance.globalSeq.Store(lb.State().Identity.PeerGlobalSeq / 2)
	la := a.dial(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := dropped.Result(ctx); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrPeerReset) {
		t.Fatal("dropped outcome", err)
	}
	// The reset and the new generation begin when the CLIENT_IDENT is
	// admitted; the identity of that generation is published when the
	// accepting side installs the session after writing SERVER_IDENT, which
	// a's Dial may return before.
	if s := linkUntil(t, lb, func(s LinkState) bool { return s.Ready || s.Closed }); s.Identity.Generation != 2 || !s.Identity.PeerRestarted || s.Resets != 1 {
		t.Fatalf("after the restart %+v", s)
	}
	sendAcked(t, lb, ping(3))
	if m := next(t, la); m.Message.Sequence != 1 || m.Message.Front[0] != 3 {
		t.Fatalf("first message of the new generation %+v", m)
	}
}

// A message Decode refuses is neither acknowledged nor delivered, and the
// link ends wrapping ErrLinkMessageRefused and the decoder's error.
//
//spec:unit OSD daemon peering and replication messages
func TestLosslessDecodeRefusalEndsTheLink(t *testing.T) {
	refused := errors.New("refused by the decoder")
	decode := func(c *LosslessConfig) {
		c.Decode = func(m message.Message) (any, error) {
			if m.Front[0] == 0xff {
				return nil, refused
			}
			return fmt.Sprint(m.Front[0]), nil
		}
	}
	a, b := newMonEndpoint(t, 0, messengertest.Key(t, cephx.AES, 0x53), nil), newMonEndpoint(t, 1, messengertest.Key(t, cephx.AES, 0x53), decode)
	la := a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, la, ping(7))
	if m := next(t, lb); m.Decoded != "7" {
		t.Fatalf("decoded %+v", m)
	}
	bad, err := la.Send(context.Background(), 1, ping(0xff))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := lb.Next(ctx); !errors.Is(err, ErrLinkMessageRefused) || !errors.Is(err, refused) {
		t.Fatal("refused message", err)
	}
	if s := lb.State(); s.InSeq != 1 {
		t.Fatalf("the refused message advanced the inbound sequence %+v", s)
	}
	// The sender never sees it acknowledged: the restarted acceptor side
	// answers the resumption with a full reset (MON policy).
	var unknown *OutcomeUnknownError
	if err := bad.Result(ctx); !errors.As(err, &unknown) {
		t.Fatal("refused message outcome", err)
	}
}

// WrittenIn counts later distinct generations only: once the bounded list
// is full, a rewrite in the latest generation (a resumption within it) is
// not counted as another one.
//
//spec:unit OSD daemon peering and replication messages
func TestOutboundWrittenInCountsDistinctGenerations(t *testing.T) {
	o := &Outbound{}
	for g := uint64(1); g <= maxWrittenGenerations+1; g++ {
		o.noteWrittenLocked(g)
		o.noteWrittenLocked(g)
	}
	o.noteWrittenLocked(maxWrittenGenerations + 1)
	if len(o.writtenIn) != maxWrittenGenerations || o.writtenIn[maxWrittenGenerations-1] != maxWrittenGenerations || o.writtenMore != 1 {
		t.Fatal("written in", o.writtenIn, "more", o.writtenMore)
	}
	o.noteWrittenLocked(maxWrittenGenerations + 2)
	o.noteWrittenLocked(maxWrittenGenerations + 2)
	if o.writtenMore != 2 {
		t.Fatal("more after a later generation", o.writtenMore)
	}
}

// With no transport goroutines, only received can own the mutex at the
// barrier. TryLock establishes exclusion independently of scheduling.
//
//spec:unit MDS daemon peer and client sessions
func TestLosslessDecodeSerializesPublication(t *testing.T) {
	for _, op := range []string{"state", "next", "send", "close"} {
		t.Run(op, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			entered, resume := make(chan struct{}), make(chan struct{})
			r := &Lossless{links: make(map[ceph.Address]*Link)}
			r.config = LosslessConfig{MaxInboundMessages: 1, MaxQueued: 1, MessageLimit: 1024,
				DecodeSession: func(_ *Link, id LinkIdentity, _ message.Message) (any, error) {
					close(entered)
					select {
					case <-resume:
						return id.Generation, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}
			l := r.newLinkLocked(nil)
			l.beginSessionLocked()
			received := make(chan bool, 1)
			go func() { received <- l.received(0, message.Message{Sequence: 1}) }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("decoder did not start")
			}
			if l.mu.TryLock() {
				l.mu.Unlock()
				t.Fatal("decoder ran outside the link lock")
			}
			started, finished := make(chan struct{}), make(chan error, 1)
			go func() {
				close(started)
				var err error
				switch op {
				case "state":
					if l.State().InSeq != 1 {
						err = errors.New("snapshot preceded publication")
					}
				case "next":
					var m LinkMessage
					m, err = l.Next(ctx)
					if err == nil && (m.Message.Sequence != 1 || m.Decoded != uint64(1)) {
						err = errors.New("wrong delivery")
					}
				case "send":
					_, err = l.Send(ctx, 1, ping(1))
				case "close":
					l.Close()
				}
				finished <- err
			}()
			<-started
			select {
			case err := <-finished:
				t.Fatalf("%s completed during decode: %v", op, err)
			default:
			}
			close(resume)
			select {
			case ok := <-received:
				if !ok {
					t.Fatal("receive rejected")
				}
			case <-ctx.Done():
				t.Fatal("receive stalled")
			}
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("operation stalled")
			}
			if state := l.State(); state.InSeq != 1 || state.Closed != (op == "close") || (op == "send" && state.Queued != 1) {
				t.Fatalf("after decode: %+v", state)
			}
		})
	}
}
