package messenger

import (
	"bytes"
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"net/netip"

	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of messenger.Lossless between two Go MON-role endpoints over
// loopback TCP, with real MON-peer authorizers. They establish the session
// state machine (resumption, full reset, restart detection, generations,
// send outcomes, bounds), not interoperability with a stock MON, which the
// native MON-role tests cover.

// monPeerIdentity is the MON-peer identity check of the MON role.
func monPeerIdentity(p AcceptedPeer) error {
	if ticketOf(p.Auth).EntityType != uint32(ceph.EntityTypeMon) || ticketOf(p.Auth).EntityID != "" || ticketOf(p.Auth).GlobalID != 0 {
		return ErrPeerIdentity
	}
	return nil
}

type monEndpoint struct {
	t        *testing.T
	rank     uint64
	key      cephx.Key
	listener net.Listener
	addr     ceph.Address
	mu       sync.Mutex
	reg      *Lossless
	links    chan *Link
	refused  chan error
	wg       sync.WaitGroup
	config   LosslessConfig
	accepts  []Compression // guarded by mu
}

func newMonEndpoint(t *testing.T, rank uint64, key cephx.Key, tune func(*LosslessConfig)) *monEndpoint {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := &monEndpoint{t: t, rank: rank, key: key, listener: listener, links: make(chan *Link, 8), refused: make(chan error, 8)}
	e.addr = ceph.Address{Type: 2, Endpoint: listener.Addr().(*net.TCPAddr).AddrPort()}
	e.config = LosslessConfig{
		Self: 1, PeerType: 1, Name: rank, Addresses: []ceph.Address{e.addr},
		Supported: testPeerFeatures, Required: testPeerRequiredFeatures, Mode: CRCMode,
		HandshakeLimit: 64 << 10, MessageLimit: 1 << 20,
		Authenticator: func() (Authenticator, error) {
			a, err := cephx.NewMonPeerAuthorizer(e.key, cephx.AuthorizerTicket{AllowAll: true, TTL: time.Hour})
			return cephxAuth{a}, err
		},
		Dial: func(ctx context.Context, a ceph.Address) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "tcp", a.Endpoint.String())
		},
		HandshakeTimeout: 5 * time.Second, InitialBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
	}
	if tune != nil {
		tune(&e.config)
	}
	e.restart()
	e.wg.Add(1)
	go e.serve()
	t.Cleanup(e.close)
	return e
}

// restart replaces the endpoint's sessions, as a restarted MON would.
func (e *monEndpoint) restart() {
	reg, err := NewLossless(e.config)
	if err != nil {
		e.t.Fatal(err)
	}
	e.mu.Lock()
	old := e.reg
	e.reg = reg
	e.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

func (e *monEndpoint) registry() *Lossless {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reg
}

func (e *monEndpoint) serve() {
	defer e.wg.Done()
	for {
		conn, err := e.listener.Accept()
		if err != nil {
			return
		}
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			reg := e.registry()
			policy := AcceptPolicy{
				Self: 1, ServerID: e.rank, Addresses: []ceph.Address{e.addr},
				Peers: map[uint8]AcceptPeerFeatures{1: {testPeerFeatures, testPeerRequiredFeatures}},
				Mode:  CRCMode, Verifier: monPeerVerifier(func() (cephx.Key, bool) { return e.key, true }),
				HandshakeLimit: 64 << 10, MessageLimit: 1 << 20, GlobalSeq: reg.NextGlobalSeq,
				Authorize:     func(context.Context, AcceptedPeer) error { return nil },
				CheckIdentity: monPeerIdentity, Lossless: []*Lossless{reg},
			}
			policy.Timeout = 5 * time.Second
			e.mu.Lock()
			policy.Compression = map[uint8][]Compression{1: e.accepts}
			e.mu.Unlock()
			_, peer, err := Accept(context.Background(), conn, policy)
			if err != nil {
				e.refused <- err
				return
			}
			if peer.Published {
				e.links <- peer.Link
			}
		}()
	}
}

func (e *monEndpoint) close() {
	_ = e.listener.Close()
	e.registry().Close()
	e.wg.Wait()
}

func (e *monEndpoint) dial(t *testing.T, peer *monEndpoint) *Link {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l, err := e.registry().Dial(ctx, []ceph.Address{peer.addr}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (e *monEndpoint) published(t *testing.T) *Link {
	t.Helper()
	select {
	case l := <-e.links:
		return l
	case err := <-e.refused:
		t.Fatalf("accepted connection failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no published link")
	}
	return nil
}

func ping(n byte) message.Message {
	return message.Message{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{n}}
}

func sendAcked(t *testing.T, l *Link, m message.Message) *Outbound {
	t.Helper()
	o, err := l.Send(context.Background(), l.Identity().Generation, m)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := o.Result(ctx); err != nil {
		t.Fatalf("send outcome: %v", err)
	}
	return o
}

func next(t *testing.T, l *Link) LinkMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m, err := l.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestLosslessEstablishesAndResumesWithoutDuplicates(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x41)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	lb := b.published(t)
	ia, ib := la.Identity(), lb.Identity()
	if ia.Generation != 1 || ib.Generation != 1 || !ia.Dialed || ib.Dialed || ia.PeerID != 1 || ib.PeerID != 0 {
		t.Fatalf("identities %+v %+v", ia, ib)
	}
	if ticketOf(ib.Auth).EntityType != uint32(ceph.EntityTypeMon) || ticketOf(ib.Auth).GlobalID != 0 || ia.Features != testPeerFeatures || ib.Features != testPeerFeatures {
		t.Fatalf("accepted identity %+v", ib)
	}
	sendAcked(t, la, ping(1))
	if m := next(t, lb); m.Generation != 1 || m.Message.Sequence != 1 || m.Message.Front[0] != 1 {
		t.Fatalf("delivered %+v", m)
	}
	sendAcked(t, lb, ping(2))
	if m := next(t, la); m.Message.Front[0] != 2 {
		t.Fatalf("delivered %+v", m)
	}
	// A forced transport break: the dialing side resumes on its next send.
	la.Break()
	sendAcked(t, la, ping(3))
	if m := next(t, lb); m.Generation != 1 || m.Message.Sequence != 2 || m.Message.Front[0] != 3 {
		t.Fatalf("resumed delivery %+v", m)
	}
	sa := la.State()
	if sa.Resumes != 1 || sa.Identity.Generation != 1 || sa.Resets != 0 {
		t.Fatalf("connector state %+v", sa)
	}
	// The accepting side breaks: with something queued it dials the peer's
	// address and resumes, as native _fault does for a non-server policy.
	lb.Break()
	sendAcked(t, lb, ping(4))
	if m := next(t, la); m.Generation != 1 || m.Message.Front[0] != 4 {
		t.Fatalf("resumed delivery %+v", m)
	}
	if s := lb.State(); s.Resumes != 2 || s.Identity.Generation != 1 {
		t.Fatalf("acceptor state %+v", s)
	}
}

func TestLosslessFullResetFromARestartedAcceptor(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x42)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	b.published(t)
	sendAcked(t, la, ping(1))
	la.Break()
	b.restart()
	// The queued message is never written: the restarted peer answers the
	// resumption with a full SESSION_RESET, which discards it.
	o, err := la.Send(context.Background(), 1, ping(2))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := o.Result(ctx); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrPeerReset) {
		t.Fatalf("outcome after full reset: %v", err)
	}
	lb := b.published(t)
	if s := la.State(); s.Resets != 1 || s.Identity.Generation != 2 || lb.Identity().Generation != 1 {
		t.Fatalf("after full reset %+v", s)
	}
	if _, err := la.Send(context.Background(), 1, ping(3)); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("old generation send: %v", err)
	}
	sendAcked(t, la, ping(4))
	if m := next(t, lb); m.Generation != 1 || m.Message.Sequence != 1 || m.Message.Front[0] != 4 {
		t.Fatalf("new session delivery %+v", m)
	}
}

func TestLosslessRestartedConnectorResetsTheExistingSession(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x43)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, lb, ping(1))
	a.restart()
	// A global sequence below the existing session's peer global sequence
	// would make the restarted peer's connection stale (dropped without a
	// frame, as native handle_existing_connection does for a READY one).
	a.registry().instance.globalSeq.Store(lb.State().Identity.PeerGlobalSeq + 1000)
	// The restarted peer identifies with a new client cookie: the existing
	// session is reset (resetcheck) and reused, not published again.
	la := a.dial(t, b)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		changed := lb.Changed()
		if lb.State().Identity.Generation == 2 {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("existing session not reset: %+v", lb.State())
		case l := <-b.links:
			t.Fatalf("restarted peer published a new link %p", l)
		}
	}
	if s := lb.State(); s.Resets != 1 || s.InSeq != 0 || s.OutSeq != 0 {
		t.Fatalf("reset session %+v", s)
	}
	sendAcked(t, la, ping(2))
	if m := next(t, lb); m.Generation != 2 || m.Message.Sequence != 1 {
		t.Fatalf("delivery after restart %+v", m)
	}
}

// A message the frame reader admitted, of exactly MessageLimit, is
// delivered under the default byte bound when nothing else is undelivered;
// a second one behind it still overflows that bound.
func TestLosslessDeliversAMaximumFrameIntoAnEmptyQueue(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x45)
	a := newMonEndpoint(t, 0, key, nil)
	b := newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	lb := b.published(t)
	largest := func(n byte) message.Message {
		m := ping(n)
		m.Front = bytes.Repeat([]byte{n}, int(b.config.MessageLimit)-41)
		return m
	}
	if m := largest(1); m.FrameSize() != uint64(b.config.MessageLimit) {
		t.Fatalf("frame size %d", m.FrameSize())
	}
	sendAcked(t, la, largest(1))
	if m := next(t, lb); m.Message.Sequence != 1 || len(m.Message.Front) != int(b.config.MessageLimit)-41 {
		t.Fatalf("delivered %d bytes at sequence %d", len(m.Message.Front), m.Message.Sequence)
	}
	sendAcked(t, la, largest(2))
	if _, err := la.Send(context.Background(), la.Identity().Generation, largest(3)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lb.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("a second undelivered maximum frame did not overflow the byte bound")
	}
	if m := next(t, lb); m.Message.Sequence != 2 {
		t.Fatalf("accepted message lost: sequence %d", m.Message.Sequence)
	}
	if _, err := lb.Next(context.Background()); !errors.Is(err, ErrLinkOverflow) {
		t.Fatalf("terminal cause %v", err)
	}
}

// A frame larger than the receiver's MessageLimit, which the sender's
// larger limit admits, ends the receiving link with ErrLinkOverflow and
// wire.ErrLimit. Faulting instead resumed the session, the sender wrote the
// same unacknowledged frame again and the receiver never progressed (a
// stock MON's MMonSync chunk carrying a store value over the Go side's
// frame limit). The receiver here is the dialing side, as the Go
// MON peer was.
func TestLosslessOversizedInboundFrameEndsTheLink(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x46)
	a := newMonEndpoint(t, 0, key, func(c *LosslessConfig) { c.MessageLimit = 128 << 10 })
	b := newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, lb, ping(1))
	if m := next(t, la); m.Message.Front[0] != 1 {
		t.Fatalf("delivered %+v", m)
	}
	oversized := ping(2)
	oversized.Front = bytes.Repeat([]byte{2}, 256<<10)
	if _, err := lb.Send(context.Background(), lb.Identity().Generation, oversized); err != nil {
		t.Fatal(err)
	}
	select {
	case <-la.Done():
	case <-time.After(5 * time.Second):
		t.Fatalf("the oversized frame did not end the link: %+v", la.State())
	}
	if err := la.Err(); !errors.Is(err, ErrLinkOverflow) || !errors.Is(err, wire.ErrLimit) {
		t.Fatalf("terminal cause %v", err)
	}
	if s := la.State(); s.Resumes != 0 || s.InSeq != 1 {
		t.Fatalf("the refused frame resumed the session or advanced it: %+v", s)
	}
}

func TestLosslessBoundsAndClose(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x44)
	a := newMonEndpoint(t, 0, key, nil)
	b := newMonEndpoint(t, 1, key, func(c *LosslessConfig) { c.MaxInboundMessages = 1 })
	la := a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, la, ping(1))
	o, err := la.Send(context.Background(), 1, ping(2))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-lb.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("overflow did not close the link")
	}
	if m := next(t, lb); m.Message.Front[0] != 1 {
		t.Fatalf("accepted message lost: %+v", m)
	}
	if _, err := lb.Next(context.Background()); !errors.Is(err, ErrLinkOverflow) {
		t.Fatalf("terminal cause %v", err)
	}
	la.Close()
	if state, cause := o.State(); state != SendUncertain || !errors.Is(cause, ErrClosed) {
		t.Fatalf("overflow send: %v %v", state, cause)
	}
	la.Close()
	if _, err := la.Send(context.Background(), 1, ping(3)); !errors.Is(err, ErrNotSent) || !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
}

func TestLosslessClosedLinkFinishesQueuedAsNotSent(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x45)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	b.published(t)
	la.mu.Lock()
	// In standby without a transport no write loop takes the constructed
	// messages before Close: a live one would write the queued one at its
	// next wake.
	la.dropTransportLocked()
	la.state = linkStandby
	o := &Outbound{done: make(chan struct{})}
	la.queue = append(la.queue, o) // queued, never written
	w := &Outbound{done: make(chan struct{}), written: true, seq: 99}
	la.sent = append(la.sent, w)
	la.mu.Unlock()
	la.Close()
	if err := o.Result(context.Background()); !errors.Is(err, ErrNotSent) {
		t.Fatalf("queued outcome %v", err)
	}
	var unknown *OutcomeUnknownError
	if err := w.Result(context.Background()); !errors.As(err, &unknown) {
		t.Fatalf("written outcome %v", err)
	}
}

// TestLosslessDecisions drives the accepting decisions of handle_reconnect
// and handle_existing_connection on constructed session states.
func TestLosslessDecisions(t *testing.T) {
	low := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}
	high := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:3300")}
	if !addrLess(low, high) || addrLess(high, low) {
		t.Fatal("address order")
	}
	newReg := func(self ceph.Address) *Lossless {
		r, err := NewLossless(LosslessConfig{Self: 1, PeerType: 1, Addresses: []ceph.Address{self}, Supported: testPeerFeatures,
			Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Dial: noDial, Authenticator: noAuthenticator})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.Close)
		return r
	}
	link := func(r *Lossless, peer ceph.Address, state linkState, cc, sc, cs, pgs uint64) *Link {
		r.mu.Lock()
		l := r.newLinkLocked([]ceph.Address{peer})
		r.mu.Unlock()
		l.state, l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = state, cc, sc, cs, pgs
		l.identity.Generation, l.established = 1, true
		return l
	}
	for _, c := range []struct {
		name            string
		self, peer      ceph.Address
		state           linkState
		replacing       bool
		cc, sc, cs, pgs uint64
		rc              reconnectRequest
		tag             transport.Tag
		payload         []byte
		claimed         bool
	}{
		{"no session", low, high, linkClosed, false, 1, 2, 1, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, transport.SessionReset, []byte{1}, false},
		{"replacing", low, high, linkReady, true, 1, 2, 1, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, transport.SessionRetryGlobal, u64Payload(5), false},
		{"cookie", low, high, linkReady, false, 1, 2, 1, 5, reconnectRequest{clientCookie: 3, globalSeq: 6, connectSeq: 2}, transport.SessionReset, []byte{1}, false},
		{"partial", low, high, linkReady, false, 1, 0, 1, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, transport.SessionReset, []byte{0}, false},
		{"stale global", low, high, linkReady, false, 1, 2, 1, 7, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, transport.SessionRetryGlobal, u64Payload(7), false},
		{"stale connect", low, high, linkReady, false, 1, 2, 4, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, transport.SessionRetry, u64Payload(4), false},
		{"race lost", low, high, linkConnecting, false, 1, 2, 2, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, transport.Wait, nil, false},
		{"race won", high, low, linkConnecting, false, 1, 2, 2, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, 0, nil, true},
		{"resume", low, high, linkStandby, false, 1, 2, 1, 5, reconnectRequest{clientCookie: 1, globalSeq: 6, connectSeq: 2}, 0, nil, true},
	} {
		r := newReg(c.self)
		l := link(r, c.peer, c.state, c.cc, c.sc, c.cs, c.pgs)
		l.replacing = c.replacing
		c.rc.addresses = []ceph.Address{c.peer}
		claim, answer, err := r.reconnect(c.rc, PeerAuth{})
		if err != nil || (claim != nil) != c.claimed || answer.tag != c.tag || string(answer.payload) != string(c.payload) {
			t.Errorf("%s: claim %v answer %+v err %v", c.name, claim != nil, answer, err)
		}
		if claim != nil && (!claim.resume || l.connectSeq != c.rc.connectSeq || !l.replacing) {
			t.Errorf("%s: claim %+v link cs %d", c.name, claim, l.connectSeq)
		}
	}
	for _, c := range []struct {
		name        string
		self, peer  ceph.Address
		state       linkState
		replacing   bool
		cc, sc, pgs uint64
		cookie, gs  uint64
		tag         transport.Tag
		claimed     bool
		resets      uint64
	}{
		{"replacing", low, high, linkReady, true, 1, 2, 5, 1, 6, transport.Wait, false, 0},
		{"stale", low, high, linkReady, false, 1, 2, 7, 1, 6, 0, false, 0},
		{"restarted", low, high, linkReady, false, 1, 2, 5, 3, 6, 0, true, 1},
		{"continue", low, high, linkConnecting, false, 1, 0, 5, 1, 6, 0, true, 0},
		{"race lost", low, high, linkConnecting, false, 4, 0, 5, 3, 6, transport.Wait, false, 0},
		{"race won", high, low, linkConnecting, false, 4, 0, 5, 3, 6, 0, true, 0},
		{"stale while connecting", low, high, linkConnecting, false, 4, 2, 7, 3, 6, 0, false, 0},
	} {
		r := newReg(c.self)
		l := link(r, c.peer, c.state, c.cc, c.sc, 0, c.pgs)
		l.replacing = c.replacing
		claim, answer, err := r.clientIdent(AcceptedPeer{Addresses: []ceph.Address{c.peer}, PeerCookie: c.cookie, PeerGlobalSeq: c.gs}, 0, 0)
		if (claim != nil) != c.claimed || answer.tag != c.tag || (c.pgs > c.gs) != (err != nil) || l.resets != c.resets {
			t.Errorf("%s: claim %v answer %+v err %v resets %d", c.name, claim != nil, answer, err, l.resets)
		}
		if claim != nil && (claim.fresh || claim.serverCookie == 0 || l.clientCookie != c.cookie || l.inSeq != 0) {
			t.Errorf("%s: claim %+v", c.name, claim)
		}
	}
}

// A Send refused by the queue bound copies nothing (SPEC: bulk inputs are
// copied only after admission), and the slot it was refused for is free
// again once the queue drains.
func TestLosslessRefusedSendsCopyNothing(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x46)
	var unreachable atomic.Bool
	a := newMonEndpoint(t, 0, key, func(c *LosslessConfig) {
		c.MaxQueued = 1
		dial := c.Dial
		c.Dial = func(ctx context.Context, addr ceph.Address) (net.Conn, error) {
			if unreachable.Load() {
				return nil, errors.New("synthetic unreachable peer")
			}
			return dial(ctx, addr)
		}
	})
	b := newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	lb := b.published(t)
	unreachable.Store(true)
	la.Break()
	big := message.Message{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: make([]byte, 768<<10)}
	big.Front[0] = 1
	generation := la.Identity().Generation
	queued, err := la.Send(context.Background(), generation, big)
	if err != nil {
		t.Fatal(err)
	}
	const refused = 16
	allocated := alloctest.Bytes(1, func() {
		for range refused {
			if _, err := la.Send(context.Background(), generation, big); !errors.Is(err, ErrNotSent) || !errors.Is(err, wire.ErrLimit) {
				t.Errorf("send over the queue bound: %v", err)
			}
		}
	})
	if allocated >= uint64(len(big.Front)) {
		t.Fatalf("%d refused sends allocated %d bytes; a %d-byte message was copied", refused, allocated, len(big.Front))
	}
	unreachable.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := queued.Result(ctx); err != nil {
		t.Fatalf("queued send: %v", err)
	}
	if m := next(t, lb); m.Message.Front[0] != 1 {
		t.Fatalf("delivered %+v", m.Message.Type)
	}
	sendAcked(t, la, ping(2))
	if m := next(t, lb); m.Message.Front[0] != 2 {
		t.Fatalf("delivered %+v", m.Message.Type)
	}
	la.mu.Lock()
	reserved := la.reserved
	la.mu.Unlock()
	if reserved != 0 {
		t.Fatalf("%d send reservations left", reserved)
	}
}

// lossyConn reports writes as successful without sending them while down is
// set, as a connection that dies with written bytes in flight does. Each such
// write is announced on lost.
type lossyConn struct {
	net.Conn
	down *atomic.Bool
	lost chan<- struct{}
}

func (c lossyConn) Write(p []byte) (int, error) {
	if !c.down.Load() {
		return c.Conn.Write(p)
	}
	select {
	case c.lost <- struct{}{}:
	default:
	}
	return len(p), nil
}

// An ACK beyond the last written sequence is malformed: it acknowledges
// nothing, and the written message is requeued by the fault and delivered
// once after the reconnect.
func TestLosslessFutureAckAcknowledgesNothing(t *testing.T) {
	key := messengertest.Key(t, cephx.AES, 0x47)
	// While down, b receives nothing from a, so it can neither acknowledge
	// the message nor claim it when the session resumes, and a cannot
	// reconnect.
	var down atomic.Bool
	lost := make(chan struct{}, 1)
	a := newMonEndpoint(t, 0, key, func(c *LosslessConfig) {
		dial := c.Dial
		c.Dial = func(ctx context.Context, addr ceph.Address) (net.Conn, error) {
			if down.Load() {
				return nil, errors.New("synthetic unreachable peer")
			}
			conn, err := dial(ctx, addr)
			if err != nil {
				return nil, err
			}
			return lossyConn{conn, &down, lost}, nil
		}
	})
	b := newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	lb := b.published(t)
	sendAcked(t, la, ping(1))
	if m := next(t, lb); m.Message.Front[0] != 1 {
		t.Fatalf("delivered %+v", m.Message.Type)
	}
	down.Store(true)
	o, err := la.Send(context.Background(), la.Identity().Generation, ping(2))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Fatal("the message was not written")
	}
	s := la.State()
	if !s.Ready || s.Unacked != 1 || s.OutSeq != 2 {
		t.Fatalf("the message is not awaiting its ACK: %+v", s)
	}
	// Only b's write loop may use its transport's writer: holding lb.mu does
	// not wait for a frame the loop has already taken.
	lb.mu.Lock()
	lb.controlLocked(transport.Frame{Tag: transport.Ack, Segments: [][]byte{u64Payload(s.OutSeq + 1)}})
	lb.poke()
	lb.mu.Unlock()
	notReady(t, la)
	select {
	case <-o.Done():
		state, err := o.State()
		t.Fatalf("an ACK of sequence %d, never written, finished the send at %d: state %d, %v", s.OutSeq+1, s.OutSeq, state, err)
	case <-time.After(300 * time.Millisecond):
	}
	if s := la.State(); s.Queued != 1 || s.Unacked != 0 || s.Resumes != 0 {
		t.Fatalf("the malformed ACK did not requeue the message: %+v", s)
	}
	down.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := o.Result(ctx); err != nil {
		t.Fatalf("requeued send: %v", err)
	}
	if state, _ := o.State(); state != SendAcknowledged {
		t.Fatalf("state %d", state)
	}
	if m := next(t, lb); m.Message.Front[0] != 2 {
		t.Fatalf("delivered %+v", m.Message.Front)
	}
	if s := la.State(); s.Resumes == 0 {
		t.Fatalf("the session did not resume: %+v", s)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel2()
	if m, err := lb.Next(ctx2); err == nil {
		t.Fatalf("delivered twice: %+v", m.Message.Front)
	}
}

// A SESSION_RECONNECT or RECONNECT_OK acknowledging a sequence this side
// never wrote is refused before any session state changes.
func TestLosslessReconnectRefusesUnwrittenSequences(t *testing.T) {
	self := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.9:3300")}
	peer := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}
	r, err := NewLossless(LosslessConfig{Self: 1, PeerType: 1, Addresses: []ceph.Address{self}, Supported: testPeerFeatures,
		Required: testPeerRequiredFeatures, Mode: CRCMode, HandshakeLimit: 1 << 16, MessageLimit: 1 << 16, Dial: noDial, Authenticator: noAuthenticator})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	r.mu.Lock()
	l := r.newLinkLocked([]ceph.Address{peer})
	r.mu.Unlock()
	// Written up to 3: 2 acknowledged, 3 requeued at the front of the queue.
	requeued := &Outbound{done: make(chan struct{}), seq: 3, written: true}
	l.mu.Lock()
	l.state, l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = linkStandby, 1, 2, 1, 5
	l.identity.Generation, l.established = 1, true
	l.outSeq, l.queue = 2, []*Outbound{requeued}
	l.mu.Unlock()
	rc := reconnectRequest{addresses: []ceph.Address{peer}, clientCookie: 1, globalSeq: 6, connectSeq: 2, messageSeq: 4}
	if claim, _, err := r.reconnect(rc, PeerAuth{}); claim != nil || !errors.Is(err, message.ErrFrame) {
		t.Fatalf("reconnect acknowledging 4: claim %v, %v", claim != nil, err)
	}
	l.mu.Lock()
	unchanged := l.state == linkStandby && !l.replacing && l.connectSeq == 1 && l.outSeq == 2 && len(l.queue) == 1
	l.mu.Unlock()
	if !unchanged {
		t.Fatal("a refused reconnect changed the session")
	}
	if signaledDone(requeued.done) {
		t.Fatal("a refused reconnect finished a requeued send")
	}

	// The connector's RECONNECT_OK, for its attempt in progress.
	l.mu.Lock()
	l.state, l.attempt = linkConnecting, 7
	l.mu.Unlock()
	_, tr, err := l.answer(7, transport.Frame{Tag: transport.SessionReconnectOK, Segments: [][]byte{u64Payload(4)}}, &authenticatedChannel{})
	if tr != nil || !errors.Is(err, message.ErrFrame) {
		t.Fatalf("RECONNECT_OK acknowledging 4: transport %v, %v", tr != nil, err)
	}
	l.mu.Lock()
	pending := l.pending
	l.mu.Unlock()
	if pending.resume {
		t.Fatal("a refused RECONNECT_OK recorded a resumption")
	}
	if _, tr, err := l.answer(7, transport.Frame{Tag: transport.SessionReconnectOK, Segments: [][]byte{u64Payload(3)}}, &authenticatedChannel{}); tr == nil || err != nil {
		t.Fatalf("RECONNECT_OK acknowledging 3: transport %v, %v", tr != nil, err)
	}
}

func signaledDone(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
