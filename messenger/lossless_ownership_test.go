package messenger

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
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

// An answer belongs to the frame the attempt sent; any other fails the
// attempt before the session changes.
func TestLinkRefusesAnswersToTheOtherFrame(t *testing.T) {
	ident := func() []byte {
		a := acceptor{policy: AcceptPolicy{ServerID: 9, Addresses: []ceph.Address{highAddress}}, peer: AcceptedPeer{ServerGlobalSeq: 13},
			masks: AcceptPeerFeatures{testPeerFeatures, testPeerRequiredFeatures}, claim: &linkClaim{serverCookie: 77}}
		return a.serverIdentPayload()
	}()
	for _, c := range []struct {
		name         string
		serverCookie uint64
		tag          transport.Tag
		payload      []byte
	}{
		{"SERVER_IDENT to a reconnect", 2, transport.ServerIdent, ident},
		{"IDENT_MISSING_FEATURES to a reconnect", 2, transport.IdentMissingFeatures, u64Payload(1)},
		{"RECONNECT_OK to an identification", 0, transport.SessionReconnectOK, u64Payload(0)},
		{"RETRY to an identification", 0, transport.SessionRetry, u64Payload(1)},
		{"RETRY_GLOBAL to an identification", 0, transport.SessionRetryGlobal, u64Payload(1)},
		{"RESET to an identification", 0, transport.SessionReset, []byte{1}},
	} {
		l := decisionLink(decisionRegistry(t, PeerReuse), linkConnecting)
		l.serverCookie = c.serverCookie
		before := l.State()
		f, tr, err := l.answer(l.attempt, transport.Frame{Tag: c.tag, Segments: [][]byte{c.payload}}, &authenticatedChannel{})
		if !errors.Is(err, message.ErrFrame) || tr != nil || f.Tag != 0 {
			t.Errorf("%s: frame %d transport %v error %v", c.name, f.Tag, tr != nil, err)
		}
		after := l.State()
		if after.Identity.Generation != before.Identity.Generation || after.ClientCookie != before.ClientCookie ||
			after.ServerCookie != before.ServerCookie || after.ConnectSeq != before.ConnectSeq || after.Resets != 0 {
			t.Errorf("%s: session changed from %+v to %+v", c.name, before, after)
		}
	}
}

// MarkDown during the backoff of a redial ends the redial without another
// connection.
func TestMarkDownEndsARedialInItsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := decisionRegistry(t, PeerReuse)
		dials := 0
		r.config.Dial = func(context.Context, ceph.Address) (net.Conn, error) {
			dials++
			return nil, errors.New("peer down")
		}
		l := decisionLink(r, linkStandby)
		l.mu.Lock()
		l.startDialLocked()
		l.mu.Unlock()
		synctest.Wait() // The first dial failed and redial is waiting on its timer.
		start := time.Now()
		if !r.MarkDown([]ceph.Address{highAddress}, nil) {
			t.Fatal("no link to mark down")
		}
		r.wg.Wait()
		if elapsed := time.Since(start); elapsed != 0 || dials != 1 {
			t.Fatalf("redial ended after %v with %d dials", elapsed, dials)
		}
	})
}

// Dial returns the link once the peer's own connection has taken it over,
// although its own attempt still waits for an answer.
func TestDialReturnsALinkThePeerTookOver(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x72)
	a, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	if addrLess(a.addr, b.addr) {
		a, b = b, a // the lower address wins the connection race
	}
	silent, held := messengertest.TCPPair(t)
	t.Cleanup(func() { _ = silent.Close(); _ = held.Close() })
	dialing := make(chan struct{})
	a.config.Dial = func(context.Context, ceph.Address) (net.Conn, error) { close(dialing); return held, nil }
	a.config.HandshakeTimeout = 20 * time.Second
	a.restart()
	type result struct {
		link *Link
		err  error
	}
	done := make(chan result, 1)
	go func() {
		l, err := a.registry().Dial(context.Background(), []ceph.Address{b.addr}, nil)
		done <- result{l, err}
	}()
	<-dialing
	b.dial(t, a)
	select {
	case r := <-done:
		if r.err != nil || !r.link.State().Ready || r.link.Identity().Dialed {
			t.Fatalf("taken-over dial: %v", r.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Dial waits for its superseded attempt")
	}
}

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
	c.abort(errors.New("synthetic failure"))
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
	ident := clientIdentification{[]ceph.Address{highAddress}, f.address, 3, 12, ^uint64(0), RequiredFeatures, sessionFlagLossy, 0}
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
	// Leave room for a slow banner and authentication before Authorize.
	time.Sleep(320 * time.Millisecond)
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
			first.abort(errors.New("synthetic SERVER_IDENT write failure"))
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

// A frame the writer cannot encode ends the link once instead of
// redialing for a write that fails again.
func TestUnwritableFrameEndsTheLink(t *testing.T) {
	key := messengertest.Key(t, cephx.AES256K, 0x74)
	var dials atomic.Int32
	a := newMonEndpoint(t, 0, key, func(c *LosslessConfig) {
		dial := c.Dial
		c.Dial = func(ctx context.Context, address ceph.Address) (net.Conn, error) {
			dials.Add(1)
			return dial(ctx, address)
		}
	})
	b := newMonEndpoint(t, 1, key, nil)
	la := a.dial(t, b)
	b.published(t)
	// Send refuses such a message; queue it as a defect past that check would.
	o := &Outbound{link: la, generation: 1, done: make(chan struct{}), message: message.Message{Type: 1, Version: 1, Front: make([]byte, 2<<20)}}
	la.mu.Lock()
	la.queue = append(la.queue, o)
	la.poke()
	la.mu.Unlock()
	select {
	case <-la.Done():
	case <-time.After(2 * time.Second):
		t.Fatalf("link still open after %d dials", dials.Load())
	}
	if !errors.Is(la.Err(), wire.ErrLimit) || dials.Load() != 1 {
		t.Fatalf("cause %v after %d dials", la.Err(), dials.Load())
	}
}

func TestNewLosslessRequiresTheDialingFunctions(t *testing.T) {
	config := decisionRegistry(t, PeerReuse).config
	for name, edit := range map[string]func(*LosslessConfig){
		"dial":          func(c *LosslessConfig) { c.Dial = nil },
		"authenticator": func(c *LosslessConfig) { c.Authenticator = nil },
	} {
		c := config
		edit(&c)
		if r, err := NewLossless(c); err == nil {
			r.Close()
			t.Errorf("a dialing policy without %s admitted", name)
		}
	}
}

// Refused reports what this side decided about the peer, not a registry
// that closed.
func TestAcceptErrorClassifiesRegistryAnswers(t *testing.T) {
	r := decisionRegistry(t, BoundServer)
	decisionLink(r, linkStandby).identity.Auth = PeerAuth{GlobalID: 1}
	a := &acceptor{policy: AcceptPolicy{Lossless: r, CheckIdentity: func(AcceptedPeer) error { return nil }}}
	a.peer.PeerType, a.peer.Auth = 1, PeerAuth{GlobalID: 2}
	rc := reconnectRequest{addresses: []ceph.Address{highAddress}, clientCookie: 1, serverCookie: 2, globalSeq: 6, connectSeq: 2}
	refused := false
	if _, err := a.reconnectLossless(wire.NewDecoder(rc.payload()), &refused); !errors.Is(err, ErrPeerIdentity) || !refused {
		t.Errorf("another entity's reconnect: refused %v, %v", refused, err)
	}
	key := messengertest.Key(t, cephx.AES256K, 0x75)
	e, b := newMonEndpoint(t, 0, key, nil), newMonEndpoint(t, 1, key, nil)
	b.registry().Close()
	if _, err := e.registry().Dial(context.Background(), []ceph.Address{b.addr}, nil); err == nil {
		t.Fatal("dialed a closed registry")
	}
	acceptRefusal(t, acceptResult{err: <-b.refused}, AcceptIdentification, false, ErrClosed)
}

func TestLinkReleasesAcknowledgedPayloads(t *testing.T) {
	l := decisionLink(decisionRegistry(t, PeerReuse), linkReady)
	var handles []*Outbound
	for i := byte(1); i <= 5; i++ {
		o, err := l.Send(t.Context(), 1, message.Message{Front: []byte{i}, Middle: []byte{i}, Data: []byte{i}})
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, o)
	}
	// No workers run on this link. Keep each backing array across the moves.
	queue := l.queue
	for range 4 {
		l.nextOutboundLocked()
	}
	if queue[0] != nil || queue[3] != nil || queue[4] != handles[4] {
		t.Fatal("writer retained or displaced an outbound")
	}
	sent := l.sent
	l.ackLocked(1)
	if sent[0] != nil || sent[1] != handles[1] {
		t.Fatal("sent prefix retained or suffix lost")
	}
	l.requeueLocked()
	requeued := l.queue
	l.discardRequeuedUpToLocked(2)
	if requeued[0] != nil || requeued[1] != handles[2] {
		t.Fatal("requeued prefix retained or suffix lost")
	}
	for _, o := range handles[:2] {
		if o.message.Front != nil || o.message.Middle != nil || o.message.Data != nil {
			t.Fatal("completed handle kept message bytes")
		}
		written, more := o.WrittenIn()
		if err := o.Result(t.Context()); err != nil || o.AcknowledgedIn() != 1 || o.Generation() != 1 || len(written) != 1 || written[0] != 1 || more != 0 {
			t.Fatalf("lost completion history: %v, %v", err, written)
		}
	}
	for i := byte(3); i <= 5; i++ {
		m := l.nextOutboundLocked()
		if m.Sequence != uint64(i) || m.Front[0] != i || m.Middle[0] != i || m.Data[0] != i {
			t.Fatalf("out of order at %d: %+v", i, m)
		}
	}
}

func TestTerminalReaderRemovesOnlyItsLink(t *testing.T) {
	for _, reason := range []string{"size", "overflow", "decode", "replacement"} {
		t.Run(reason, func(t *testing.T) {
			r := decisionRegistry(t, StatefulServer)
			l := decisionLink(r, linkReady)
			var frames bytes.Buffer
			w := transport.NewWriter(&frames, 0)
			first := message.Message{Sequence: 1, Front: []byte("accepted")}
			second := message.Message{Sequence: 2}
			want := ErrLinkOverflow
			switch reason {
			case "size":
				second.Data = make([]byte, r.config.MessageLimit)
			case "overflow":
				r.config.MaxInboundMessages = 1
			default:
				want = ErrLinkMessageRefused
				r.config.Decode = func(m message.Message) (any, error) {
					if m.Sequence == 2 {
						return nil, errors.New("refused")
					}
					return nil, nil
				}
			}
			for _, m := range []message.Message{first, second} {
				if err := w.Write(transport.MessageFrame(m)); err != nil {
					t.Fatal(err)
				}
			}
			tr := &Transport{reader: transport.NewReader(&frames, r.config.MessageLimit)}
			var replacement *Link
			if reason == "replacement" {
				// Hold off registry removal until the same address has a new owner.
				r.mu.Lock()
				r.wg.Add(1)
				go l.readLoop(tr, l.attempt)
				select {
				case <-l.Done():
					replacement = r.newLinkLocked([]ceph.Address{highAddress})
					r.mu.Unlock()
				case <-time.After(3 * time.Second):
					r.mu.Unlock()
					t.Fatal("reader failed to close link")
				}
				r.wg.Wait()
			} else {
				r.wg.Add(1)
				l.readLoop(tr, l.attempt)
			}
			if !errors.Is(l.Err(), want) || r.links[l.key] != replacement {
				t.Fatalf("cause %v, registry size %d", l.Err(), len(r.links))
			}
			if m := next(t, l); string(m.Message.Front) != "accepted" {
				t.Fatal("lost accepted message")
			}
		})
	}
}
