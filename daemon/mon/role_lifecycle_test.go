package mon

import (
	"bytes"
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Synthetic checks of MON-role admission, ownership and send bounds
// between Go endpoints and this repository's own session code (no stock
// daemon is involved).

// syntheticMgr accepts one mon-mgrc connection as a MGR (numeric name
// 4100, rotating secret ID 12) with this repository's acceptor and sends
// its transport, or nil when the handshake failed.
func syntheticMgr(t *testing.T, secret ceph.Key) (ceph.Address, <-chan *messenger.Transport) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	addr := ceph.Address{Type: 2, Endpoint: ln.Addr().(*net.TCPAddr).AddrPort()}
	target := slices.Clone([]ceph.Address{addr})[0]
	out := make(chan *messenger.Transport, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			out <- nil
			return
		}
		tr, _, err := messenger.Accept(context.Background(), conn, messenger.AcceptPolicy{Timeout: 5 * time.Second,
			Self: uint8(ceph.EntityTypeMgr), ServerID: 4100, Addresses: []ceph.Address{target},
			Peers:          map[uint8]messenger.AcceptPeerFeatures{1: {Supported: policy.MgrClientPeerFeatures, Required: messenger.RequiredFeatures | 1 | 1<<9}},
			Mode:           messenger.SecureMode,
			Verifier:       policy.ServiceVerifier(ceph.EntityTypeMgr, func(id uint64) (cephx.Key, bool) { return cephx.FromKey(secret), id == 12 }),
			HandshakeLimit: 1 << 16, MessageLimit: 1 << 20, GlobalSeq: func() uint64 { return 1 },
			Authorize: func(context.Context, messenger.AcceptedPeer) error { return nil },
			CheckIdentity: func(p messenger.AcceptedPeer) error {
				if t := policy.PeerTicket(p.Auth); t.EntityType != uint32(ceph.EntityTypeMon) || t.EntityID != "" || t.GlobalID != 0 {
					return messenger.ErrPeerIdentity
				}
				return nil
			},
		})
		if err != nil {
			t.Logf("synthetic MGR: %v", err)
			_ = conn.Close()
			out <- nil
			return
		}
		t.Cleanup(func() { _ = tr.Conn.Close() })
		out <- tr
	}()
	return addr, out
}

func mgrTransport(t *testing.T, ch <-chan *messenger.Transport) *messenger.Transport {
	t.Helper()
	select {
	case tr := <-ch:
		if tr == nil {
			t.Fatal("synthetic MGR handshake failed")
		}
		return tr
	case <-time.After(5 * time.Second):
		t.Fatal("synthetic MGR handshake did not finish")
	}
	return nil
}

// nextTransportMessage reads frames from tr until a MESSAGE arrives.
func nextTransportMessage(t *testing.T, tr *messenger.Transport) message.Message {
	t.Helper()
	m, err := readTransportMessage(tr)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// readTransportMessage reads frames from tr until a MESSAGE arrives, for
// at most 5 seconds. Unlike nextTransportMessage it may run in its own
// goroutine.
func readTransportMessage(tr *messenger.Transport) (message.Message, error) {
	if err := tr.Conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return message.Message{}, err
	}
	for {
		f, err := framelink.Reader(tr).Read()
		if err != nil {
			return message.Message{}, err
		}
		if f.Tag == transport.Message {
			return transport.DecodeMessage(f)
		}
	}
}

// A dialed MON-peer session is published only after Authorize admitted it;
// a refusal (or no hook) closes it and leaves no session.
func TestMonEndpointDialMonPublishesOnlyAdmittedSessions(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x43)
	keys := &fixedKeyServer{}
	b := newMonRoleFixture(t, 1, secret, keys, admitMonPeer)
	deny := errors.New("rank 1 is not in the MonMap")
	var mu sync.Mutex
	var seen []PeerIdentity
	a := newMonRoleFixture(t, 0, secret, keys, func(_ context.Context, id PeerIdentity) error {
		mu.Lock()
		seen = append(seen, id)
		mu.Unlock()
		return deny
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
	if p != nil || !errors.Is(err, ErrPeerDenied) || !errors.Is(err, deny) {
		t.Fatalf("denied dial: %v %v", p, err)
	}
	mu.Lock()
	if len(seen) == 0 {
		mu.Unlock()
		t.Fatal("Authorize was not called for the dialed session")
	}
	id := seen[0]
	mu.Unlock()
	if !id.Dialed || !id.Lossless || id.PresentedID != 1 || id.Generation != 0 || id.Entity != "mon." {
		t.Fatalf("admission identity %+v", id)
	}
	if a.endpoint.lossless.Live(slices.Clone([]ceph.Address{b.addr})) {
		t.Fatal("a refused session was kept")
	}
	c := newMonRoleFixture(t, 2, secret, keys, nil)
	if _, err := c.endpoint.DialMon(ctx, []ceph.Address{b.addr}); !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("dial without Authorize: %v", err)
	}
	// An admitted dial is published.
	d := newMonRoleFixture(t, 3, secret, keys, admitMonPeer)
	if _, err := d.endpoint.DialMon(ctx, []ceph.Address{b.addr}); err != nil {
		t.Fatal(err)
	}
}

// Close ends a DialMon or a DialManager still in its handshake and an
// established mon-mgrc session before it returns, and refuses new dials
// without I/O.
func TestMonEndpointCloseEndsDialsAndMgrSessions(t *testing.T) {
	for _, kind := range []string{"DialMon", "DialManager"} {
		t.Run(kind, func(t *testing.T) {
			mgrSecret := monTestKey(t, cephx.AES256K, 0x52)
			mgrAddr, mgrAccepted := syntheticMgr(t, mgrSecret)
			// The Dial hook holds a dial of this address until its ctx
			// ends (the caller's 20 s or Close) and returns 300 ms later,
			// so a Close that does not cancel and join the dial returns
			// before it does.
			silent := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:9")}
			var dials atomic.Int32
			dialed := make(chan struct{}, 1)
			hookDone := make(chan struct{})
			f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x44), &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) {
				o.HandshakeTimeout = time.Minute
				o.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
					dials.Add(1)
					if address == silent.Endpoint.String() {
						defer close(hookDone)
						dialed <- struct{}{}
						<-ctx.Done()
						time.Sleep(300 * time.Millisecond)
						return nil, ctx.Err()
					}
					var d net.Dialer
					return d.DialContext(ctx, network, address)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			dial := presence.ManagerDial{Addresses: []ceph.Address{mgrAddr}, GlobalID: 4100, SecretID: 12, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}}
			mgr, err := f.endpoint.DialManager(ctx, dial)
			if err != nil {
				t.Fatal(err)
			}
			mgrTransport(t, mgrAccepted)
			pending, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			done := make(chan error, 1)
			go func() {
				var err error
				if kind == "DialMon" {
					_, err = f.endpoint.DialMon(pending, []ceph.Address{silent})
				} else {
					_, err = f.endpoint.DialManager(pending, presence.ManagerDial{Addresses: []ceph.Address{silent}, SecretID: 12, Secret: mgrSecret})
				}
				done <- err
			}()
			select {
			case <-dialed:
			case <-ctx.Done():
				t.Fatal("the silent dial did not start")
			}
			start := time.Now()
			_ = f.endpoint.Close()
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("Close took %v: it did not end the handshake", took)
			}
			select {
			case <-hookDone:
			default:
				t.Errorf("%s hook still active when Close returned", kind)
			}
			select {
			case err := <-done:
				if !errors.Is(err, messenger.ErrClosed) {
					t.Errorf("%s ended with %v, want messenger.ErrClosed", kind, err)
				}
			case <-ctx.Done():
				t.Fatalf("%s caller did not return: %v", kind, ctx.Err())
			}
			select {
			case <-mgr.Done():
			default:
				t.Error("mon-mgrc session still open after Close returned")
			}
			n := dials.Load()
			if _, err := f.endpoint.DialManager(ctx, dial); !errors.Is(err, messenger.ErrClosed) || dials.Load() != n {
				t.Errorf("DialManager after Close: %v, %d dials", err, dials.Load()-n)
			}
			if _, err := f.endpoint.DialMon(ctx, []ceph.Address{mgrAddr}); !errors.Is(err, messenger.ErrClosed) || dials.Load() != n {
				t.Errorf("DialMon after Close: %v, %d dials", err, dials.Load()-n)
			}
		})
	}
}

// MaxPendingPeers holds from admission through publication: with one slot
// held by a handshake still in Authorize, another is refused before
// Authorize, and the slot is free again once that peer was accepted.
func TestMonListenerReservesPendingSlotsThroughPublication(t *testing.T) {
	adminKey := monTestKey(t, cephx.AES256K, 0x15)
	keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES256K, 0x23), TTL: time.Hour},
		mon: ServiceSecret{ID: 4, Secret: monTestKey(t, cephx.AES256K, 0x24), TTL: time.Hour}}
	entered, release := make(chan struct{}, 4), make(chan struct{})
	f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x33), keys, func(ctx context.Context, _ PeerIdentity) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, func(o *EndpointOptions) { o.MaxPendingPeers = 1 })
	target := slices.Clone([]ceph.Address{f.addr})[0]
	type result struct {
		tr  *messenger.Transport
		err error
	}
	connect := func() <-chan result {
		out := make(chan result, 1)
		go func() {
			client, err := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
			if err != nil {
				out <- result{err: err}
				return
			}
			conn, err := net.Dial("tcp", f.addr.Endpoint.String())
			if err != nil {
				out <- result{err: err}
				return
			}
			tr, err := policy.Handshake(context.Background(), conn, policy.DialOptions{Target: target,
				Role:    1,
				Auth:    policy.MonAuth{Client: client},
				Mode:    messenger.SecureMode,
				Limit:   1 << 20,
				Timeout: 5 * time.Second})
			if tr != nil {
				t.Cleanup(func() { _ = tr.Conn.Close() })
			}
			out <- result{tr, err}
		}()
		return out
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := connect()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first client did not reach Authorize")
	}
	second := connect()
	select {
	case <-entered:
		t.Fatal("a second client reached Authorize while the only pending slot was held")
	case r := <-second:
		if r.err == nil {
			t.Fatal("second client admitted beyond MaxPendingPeers")
		}
	case <-ctx.Done():
		t.Fatal("second client neither refused nor admitted")
	}
	r, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !r.Refused || !errors.Is(r.Err, errPendingFull) {
		t.Fatalf("refusal %+v %v", r, err)
	}
	close(release)
	if res := <-first; res.err != nil {
		t.Fatal(res.err)
	}
	// The client's handshake can return before the listener finishes its
	// side; the listener publishes under the same lock that ends the
	// handshake, so once no handshake is running the peer holds the slot.
	s := f.listener.State()
	for s.Handshakes != 0 {
		select {
		case <-ctx.Done():
			t.Fatalf("listener handshake did not finish: %+v", s)
		case <-time.After(10 * time.Millisecond):
		}
		s = f.listener.State()
	}
	if s.Pending != 1 {
		t.Fatalf("pending %d", s.Pending)
	}
	accepted(t, f.listener)
	if res := <-connect(); res.err != nil {
		t.Fatalf("client after the slot was freed: %v", res.err)
	}
	accepted(t, f.listener)
}

// A message whose frame exceeds MaxFrameSize is refused before it is
// queued or written, on a MON peer, a client and a mon-mgrc session, and
// the session carries the next message without a reconnect.
func TestMonSendsRefuseOversizedFrames(t *testing.T) {
	adminKey := monTestKey(t, cephx.AES256K, 0x16)
	keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES256K, 0x25), TTL: time.Hour},
		mon: ServiceSecret{ID: 4, Secret: monTestKey(t, cephx.AES256K, 0x26), TTL: time.Hour}}
	secret := monTestKey(t, cephx.AES256K, 0x45)
	small := func(o *EndpointOptions) { o.MaxFrameSize = 1024 }
	a := newMonRoleFixtureWith(t, 0, secret, keys, admitMonPeer, small)
	b := newMonRoleFixtureWith(t, 1, secret, keys, admitMonPeer, small)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	big := presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: make([]byte, 1024-41+1)}
	fits := presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{9}}
	refused := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, messenger.ErrLimitExceeded) {
			t.Fatalf("%s oversized send: %v", what, err)
		}
	}

	pa, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
	if err != nil {
		t.Fatal(err)
	}
	pb := accepted(t, b.listener)
	s, err := pa.Send(ctx, pa.Identity().Generation, big)
	if s != nil {
		t.Fatal("oversized MON-peer send queued")
	}
	refused("MON peer", err)
	s, err = pa.Send(ctx, pa.Identity().Generation, fits)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if m, err := pb.Next(ctx); err != nil || m.Front[0] != 9 {
		t.Fatalf("%+v %v", m, err)
	}
	if state := pa.State(); state.Resumes != 0 || state.Resets != 0 {
		t.Fatalf("reconnected: state.Resumes %d state.Resets %d", state.Resumes, state.Resets)
	}

	client, err := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", a.addr.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	tr, err := policy.Handshake(ctx, conn, policy.DialOptions{Target: slices.Clone([]ceph.Address{a.addr})[0],
		Role:    1,
		Auth:    policy.MonAuth{Client: client},
		Mode:    messenger.SecureMode,
		Limit:   1 << 20,
		Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(tr.Conn)
	pc := accepted(t, a.listener)
	_, err = pc.Send(ctx, pc.Identity().Generation, big)
	refused("client", err)
	if _, err := pc.Send(ctx, pc.Identity().Generation, fits); err != nil {
		t.Fatal(err)
	}
	if m := nextTransportMessage(t, tr); m.Front[0] != 9 {
		t.Fatalf("client received %+v", m)
	}
	select {
	case <-pc.Done():
		t.Fatalf("client session ended: %v", pc.Err())
	default:
	}

	mgrSecret := monTestKey(t, cephx.AES256K, 0x53)
	mgrAddr, mgrAccepted := syntheticMgr(t, mgrSecret)
	mgr, err := a.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{mgrAddr}, GlobalID: 4100, SecretID: 12, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}})
	if err != nil {
		t.Fatal(err)
	}
	mtr := mgrTransport(t, mgrAccepted)
	refused("mon-mgrc", mgr.send(ctx, message.Message{Type: big.Type, Version: big.Version, CompatVersion: big.CompatVersion, Front: big.Front}))
	if err := mgr.send(ctx, message.Message{Type: fits.Type, Version: fits.Version, CompatVersion: fits.CompatVersion, Front: fits.Front}); err != nil {
		t.Fatal(err)
	}
	if m := nextTransportMessage(t, mtr); m.Front[0] != 9 {
		t.Fatalf("MGR received %+v", m)
	}
	select {
	case <-mgr.Done():
		t.Fatalf("mon-mgrc session ended: %v", mgr.Err())
	default:
	}
}

func TestMonMgrOptionalID(t *testing.T) {
	for _, id := range []uint64{0, 4100, 4101} {
		secret := monTestKey(t, cephx.AES256K, 0x54)
		addr, accepted := syntheticMgr(t, secret)
		f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x46), &fixedKeyServer{}, admitMonPeer, func(*EndpointOptions) {})
		_, err := f.endpoint.DialManager(t.Context(), presence.ManagerDial{Addresses: []ceph.Address{addr}, GlobalID: id, SecretID: 12, Secret: secret, Caps: presence.PeerCaps{Text: "allow *"}})
		mgrTransport(t, accepted)
		if id == 4101 {
			if !errors.Is(err, messenger.ErrPeerIdentity) {
				t.Fatalf("expected ID mismatch, got %v", err)
			}
		} else if err != nil {
			t.Fatalf("expected ID %d: %v", id, err)
		}
	}
}

// A mon-mgrc session's undelivered inbound messages are bounded by the
// endpoint's MaxBufferedMessages; overflow ends it.
func TestMonMgrSessionBoundsInboundMessages(t *testing.T) {
	mgrSecret := monTestKey(t, cephx.AES256K, 0x54)
	mgrAddr, mgrAccepted := syntheticMgr(t, mgrSecret)
	f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x46), &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) { o.MaxBufferedMessages = 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mgr, err := f.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{mgrAddr}, GlobalID: 4100, SecretID: 12, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}})
	if err != nil {
		t.Fatal(err)
	}
	tr := mgrTransport(t, mgrAccepted)
	for seq := uint64(1); seq <= 2; seq++ {
		m := message.Message{Sequence: seq, Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{byte(seq)}}
		if err := framelink.Writer(tr).Write(transport.MessageFrame(m)); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-mgr.Done():
	case <-ctx.Done():
		t.Fatal("two undelivered messages did not overflow a bound of one")
	}
	if !errors.Is(mgr.Err(), messenger.ErrLinkOverflow) {
		t.Fatalf("ended with %v", mgr.Err())
	}
}

// A message of exactly MaxFrameSize is delivered to a client peer and to a
// mon-mgrc session under the default MaxBufferedBytes when nothing else is
// undelivered, rather than overflowing that bound on its own.
func TestMonEndpointDeliversAMaximumFrameIntoAnEmptyQueue(t *testing.T) {
	const frame = 64 << 10
	largest := func() message.Message {
		m := message.Message{Sequence: 1, Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: bytes.Repeat([]byte{7}, frame-41)}
		if m.FrameSize() != frame {
			t.Fatalf("frame size %d", m.FrameSize())
		}
		return m
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	t.Run("client", func(t *testing.T) {
		adminKey := monTestKey(t, cephx.AES256K, 0x12)
		keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES256K, 0x23), TTL: time.Hour},
			mon: ServiceSecret{ID: 4, Secret: monTestKey(t, cephx.AES256K, 0x24), TTL: time.Hour}}
		f := newMonRoleFixtureWith(t, 2, monTestKey(t, cephx.AES256K, 0x32), keys, admitMonPeer, func(o *EndpointOptions) { o.MaxFrameSize = frame })
		client, err := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := net.Dial("tcp", f.addr.Endpoint.String())
		if err != nil {
			t.Fatal(err)
		}
		target := slices.Clone([]ceph.Address{f.addr})[0]
		tr, err := policy.Handshake(ctx, conn, policy.DialOptions{Target: target,
			Role:    1,
			PeerID:  policy.PeerID(2),
			Auth:    policy.MonAuth{Client: client},
			Mode:    messenger.SecureMode,
			Limit:   1 << 20,
			Timeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(tr.Conn)
		p := accepted(t, f.listener)
		if err := framelink.Writer(tr).Write(transport.MessageFrame(largest())); err != nil {
			t.Fatal(err)
		}
		in, err := p.Next(ctx)
		if err != nil || len(in.Front) != frame-41 {
			t.Fatalf("inbound %d bytes, %v", len(in.Front), err)
		}
	})
	t.Run("mgr", func(t *testing.T) {
		mgrSecret := monTestKey(t, cephx.AES256K, 0x55)
		mgrAddr, mgrAccepted := syntheticMgr(t, mgrSecret)
		f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x48), &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) { o.MaxFrameSize = frame })
		mgr, err := f.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{mgrAddr}, GlobalID: 4100, SecretID: 12, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}})
		if err != nil {
			t.Fatal(err)
		}
		tr := mgrTransport(t, mgrAccepted)
		if err := framelink.Writer(tr).Write(transport.MessageFrame(largest())); err != nil {
			t.Fatal(err)
		}
		in, err := mgr.Next(ctx)
		if err != nil || len(in.Front) != frame-41 {
			t.Fatalf("inbound %d bytes, %v (session %v)", len(in.Front), err, mgr.Err())
		}
	})
}

// A DialMon that finds a session another DialMon is still admitting does
// not return it before that admission decided.
func TestMonEndpointDialMonDoesNotShareAnUnadmittedSession(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x47)
	keys := &fixedKeyServer{}
	b := newMonRoleFixture(t, 1, secret, keys, admitMonPeer)
	entered, verdict := make(chan struct{}, 4), make(chan error)
	a := newMonRoleFixture(t, 0, secret, keys, func(ctx context.Context, id PeerIdentity) error {
		if !id.Dialed {
			return errors.New("accepted sessions are not under test")
		}
		entered <- struct{}{}
		select {
		case err := <-verdict:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
		first <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the first dial did not reach Authorize")
	}
	short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	defer stop()
	if p, err := a.endpoint.DialMon(short, []ceph.Address{b.addr}); p != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second dial during admission: %v %v", p, err)
	}
	verdict <- errors.New("refused")
	if err := <-first; !errors.Is(err, ErrPeerDenied) {
		t.Fatalf("first dial: %v", err)
	}
}

// A DialMon whose setup fails or is refused never hands its link to the
// DialMon calls that waited on it: with many callers waiting on one
// blocked first attempt, every caller gets an error and no peer.
func TestMonEndpointDialMonWaitersNeverGetAFailedSession(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x48)
	keys := &fixedKeyServer{}
	const waiters, rounds = 64, 10
	for _, kind := range []string{"failed", "denied"} {
		t.Run(kind, func(t *testing.T) {
			for round := range rounds {
				// The first dial (or admission) blocks until gate closes and
				// then fails; every later one fails at once.
				gate, entered := make(chan struct{}), make(chan struct{})
				var first atomic.Bool
				block := func() {
					if first.CompareAndSwap(false, true) {
						close(entered)
						<-gate
					}
				}
				authorize := admitMonPeer
				var dial func(context.Context, string, string) (net.Conn, error)
				if kind == "failed" {
					dial = func(context.Context, string, string) (net.Conn, error) {
						block()
						return nil, errors.New("synthetic dial failure")
					}
				} else {
					authorize = func(_ context.Context, id PeerIdentity) error {
						if !id.Dialed {
							return errors.New("accepted sessions are not under test")
						}
						block()
						return errors.New("refused")
					}
				}
				// Each round has its own peer: a denied round leaves the
				// peer a live session with a's address, and should a later
				// round's a listen at that address again (the kernel may
				// hand out the port anew), the peer may refuse its
				// CLIENT_IDENT as a stale global sequence of that session,
				// ending the first attempt before its barrier.
				b := newMonRoleFixture(t, 1, secret, keys, admitMonPeer)
				a := newMonRoleFixtureWith(t, 0, secret, keys, authorize, func(o *EndpointOptions) {
					if dial != nil {
						o.Dial = dial
					}
				})
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				type result struct {
					p   *Peer
					err error
				}
				firstResult, results := make(chan result, 1), make(chan result, waiters)
				dialMon := func(out chan<- result) {
					p, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
					out <- result{p, err}
				}
				go dialMon(firstResult)
				// The first attempt either reaches the barrier or, should it
				// end before, says how (with the peer's refusals).
				select {
				case <-entered:
				case r := <-firstResult:
					t.Fatalf("round %d: the first %s attempt ended before its barrier with peer %v, error %v; peer listener refusals %+v",
						round, kind, r.p, r.err, b.listener.State().Recent)
				case <-ctx.Done():
					t.Fatalf("round %d: the first %s attempt neither reached its barrier nor ended: %v; peer listener %+v",
						round, kind, ctx.Err(), b.listener.State())
				}
				for range waiters {
					go dialMon(results)
				}
				// Let the waiters reach the admission wait before the first
				// attempt fails.
				time.Sleep(20 * time.Millisecond)
				close(gate)
				if r := <-firstResult; r.p != nil || r.err == nil {
					t.Fatalf("round %d: the first caller got peer %v with error %v from a %s setup", round, r.p, r.err, kind)
				}
				for range waiters {
					r := <-results
					if r.p != nil || r.err == nil {
						t.Fatalf("round %d: a caller got peer %v with error %v from a %s setup", round, r.p, r.err, kind)
					}
				}
				cancel()
				_ = a.endpoint.Close()
				_ = b.endpoint.Close()
			}
		})
	}
}

// A DialMon whose own connection attempt fails after a crossed connection
// from the peer took the link over and completed does not end that
// session: the attempt no longer owns the link.
func TestMonEndpointDialMonFailureKeepsACrossedSession(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x49)
	keys := &fixedKeyServer{}
	type held struct {
		gate, entered chan struct{}
	}
	var holds [2]atomic.Pointer[held]
	fixture := func(i int) *monRoleFixture {
		return newMonRoleFixtureWith(t, uint64(i), secret, keys, admitMonPeer, func(o *EndpointOptions) {
			o.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
				if h := holds[i].Swap(nil); h != nil {
					close(h.entered)
					<-h.gate
					return nil, errors.New("synthetic late dial failure")
				}
				var d net.Dialer
				return d.DialContext(ctx, network, address)
			}
		})
	}
	x, y := fixture(0), fixture(1)
	// The accepting side takes a crossed connection over only from the
	// peer with the smaller address (native lower-address rule); a is the
	// other one, and its own dial is held.
	ai, a, b := 0, x, y
	if x.addr.Endpoint.Port() < y.addr.Endpoint.Port() {
		ai, a, b = 1, y, x
	}
	h := &held{gate: make(chan struct{}), entered: make(chan struct{})}
	holds[ai].Store(h)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	type result struct {
		p   *Peer
		err error
	}
	dialed := make(chan result, 1)
	go func() {
		p, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
		dialed <- result{p, err}
	}()
	select {
	case <-h.entered:
	case <-ctx.Done():
		t.Fatal("the held dial did not start")
	}
	pb, err := b.endpoint.DialMon(ctx, []ceph.Address{a.addr})
	if err != nil {
		t.Fatalf("crossed dial: %v", err)
	}
	close(h.gate)
	r := <-dialed
	if r.err != nil || r.p == nil {
		t.Fatalf("the superseded dial ended the crossed session: %v", r.err)
	}
	s, err := pb.Send(ctx, pb.Identity().Generation, presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{7}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if m, err := r.p.Next(ctx); err != nil || m.Front[0] != 7 {
		t.Fatalf("%+v %v", m, err)
	}
	if state := pb.State(); state.Resets != 0 {
		t.Fatalf("crossed session reset (state.Resumes %d state.Resets %d)", state.Resumes, state.Resets)
	}
}

// A canceled Next leaves a queued MGR message for a later live call.
func TestMonMgrSessionCanceledNextKeepsTheMessage(t *testing.T) {
	mgrSecret := monTestKey(t, cephx.AES256K, 0x55)
	mgrAddr, mgrAccepted := syntheticMgr(t, mgrSecret)
	f := newMonRoleFixture(t, 0, monTestKey(t, cephx.AES256K, 0x47), &fixedKeyServer{}, admitMonPeer)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mgr, err := f.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{mgrAddr}, GlobalID: 4100, SecretID: 12, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}})
	if err != nil {
		t.Fatal(err)
	}
	tr := mgrTransport(t, mgrAccepted)
	m := message.Message{Sequence: 1, Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{9}}
	if err := framelink.Writer(tr).Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
	for {
		if mgr.inbound.Len() == 1 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("the message was not queued")
		}
		time.Sleep(time.Millisecond)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := mgr.Next(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Next: %v", err)
	}
	if got, err := mgr.Next(ctx); err != nil || !errors.Is(got.DecodeErr, ErrMessageType) || got.Front[0] != 9 {
		t.Fatalf("live Next after a canceled one: %+v %v", got, err)
	}
	_ = mgr.Close()
	if _, err := mgr.Next(ctx); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal(err)
	}
	if err := mgr.enqueue(m); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Next(ctx); !errors.Is(err, messenger.ErrClosed) {
		t.Fatalf("late delivery after terminal cause: %v", err)
	}
}

// Keepalive options a ticker cannot take are refused at construction.
func TestNewMonEndpointRefusesInvalidKeepalives(t *testing.T) {
	addr := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6789")}
	endpoint := func(interval, timeout time.Duration) error {
		e, err := NewEndpoint(EndpointOptions{
			Addresses: []ceph.Address{addr}, ConnectionMode: messenger.SecureMode,
			MonSecret: func() (ceph.Key, bool) { return ceph.Key{}, false }, KeyServer: &fixedKeyServer{}, Authorize: admitMonPeer,
			KeepaliveInterval: interval, KeepaliveTimeout: timeout,
		})
		if err == nil {
			_ = e.Close()
		}
		return err
	}
	if err := endpoint(time.Second, 3*time.Second); err != nil {
		t.Fatalf("valid keepalives refused: %v", err)
	}
	for _, k := range []struct{ interval, timeout time.Duration }{{-time.Second, 0}, {-time.Second, time.Second}, {10 * time.Second, 5 * time.Second}, {0, time.Second}} {
		if endpoint(k.interval, k.timeout) == nil {
			t.Fatalf("keepalive interval %v timeout %v accepted", k.interval, k.timeout)
		}
	}
}

// smallSendBuffer is the send buffer of the MON's mon-mgrc connection
// in TestMonMgrSessionRefusedSendsCopyNothing, so that the frame of
// several hundred KiB does not sit in it unread. Shrinking the receiver's
// buffer of an established connection instead slows Linux loopback
// transfers to seconds, close to the write deadline.
const smallSendBuffer = 16 << 10

// A mon-mgrc Send copies its message only once admitted: one refused
// because every send slot is taken (MaxQueuedMessages) or because the
// session ended copies nothing, and a slot is free again after its Send.
func TestMonMgrSessionRefusedSendsCopyNothing(t *testing.T) {
	mgrSecret := monTestKey(t, cephx.AES256K, 0x56)
	mgrAddr, mgrAccepted := syntheticMgr(t, mgrSecret)
	f := newMonRoleFixtureWith(t, 0, monTestKey(t, cephx.AES256K, 0x48), &fixedKeyServer{}, admitMonPeer, func(o *EndpointOptions) {
		o.MaxQueuedMessages = 1
		o.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			// The endpoint owns the socket only once Dial succeeds, so a
			// failed option must not leave the connection open.
			if err := conn.(*net.TCPConn).SetWriteBuffer(smallSendBuffer); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return conn, nil
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mgr, err := f.endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{mgrAddr}, GlobalID: 4100, SecretID: 12, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}})
	if err != nil {
		t.Fatal(err)
	}
	tr := mgrTransport(t, mgrAccepted)
	big := presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: make([]byte, 768<<10)}
	const refused = 8
	refuse := func(stage string, send func() error) {
		t.Helper()
		allocated := alloctest.Bytes(1, func() {
			for range refused {
				if err := send(); !errors.Is(err, messenger.ErrNotSent) {
					t.Errorf("%s: %v", stage, err)
				}
			}
		})
		if allocated >= uint64(len(big.Front)) {
			t.Fatalf("%s: %d refused sends allocated %d bytes; a %d-byte message was copied", stage, refused, allocated, len(big.Front))
		}
	}
	// The one slot is held as by a Send in progress.
	mgr.sends <- struct{}{}
	refuse("all send slots taken", func() error {
		short, stop := context.WithTimeout(ctx, 5*time.Millisecond)
		defer stop()
		return mgr.send(short, message.Message{Type: big.Type, Version: big.Version, CompatVersion: big.CompatVersion, Front: big.Front})
	})
	<-mgr.sends
	big.Front[0] = 3
	// Send returns once the frame is written, which needs the MGR to read
	// it whenever the frame exceeds what the socket buffers hold (with
	// the small send buffer, the default receive buffer on macOS does not
	// hold it), so the MGR reads meanwhile.
	type delivery struct {
		m   message.Message
		err error
	}
	delivered := make(chan delivery, 1)
	go func() {
		m, err := readTransportMessage(tr)
		delivered <- delivery{m, err}
	}()
	if err := mgr.send(ctx, message.Message{Type: big.Type, Version: big.Version, CompatVersion: big.CompatVersion, Front: big.Front}); err != nil {
		t.Fatalf("send with a free slot: %v", err)
	}
	if d := <-delivered; d.err != nil {
		t.Fatalf("MGR read: %v", d.err)
	} else if d.m.Front[0] != 3 {
		t.Fatalf("delivered %d", d.m.Front[0])
	}
	if n := len(mgr.sends); n != 0 {
		t.Fatalf("%d send slots still held", n)
	}
	_ = mgr.Close()
	refuse("ended session", func() error {
		return mgr.send(ctx, message.Message{Type: big.Type, Version: big.Version, CompatVersion: big.CompatVersion, Front: big.Front})
	})
}
