package mgr

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of the public MGR listener: admission, publication,
// delivery, bounds, cancellation and shutdown. The peer below is a test
// OSD built from this repository's frame and CephX code, so these tests
// are not interoperability evidence; the native MGR acceptor test is.

type listenerFixture struct {
	mon      *daemontest.FakeMon
	daemon   *Daemon
	bound    net.Listener
	listener presence.Listener
	address  ceph.Address
	ring     cephx.Key
}

func newListenerFixture(t *testing.T, options presence.ListenerOptions) *listenerFixture {
	t.Helper()
	f := &listenerFixture{mon: daemontest.NewFakeMon(t)}
	d, err := Dial(context.Background(), mgrOptions(f.mon))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	f.daemon = d
	ring, _ := clienttest.CredentialKey(t)
	f.ring = cephx.FromKey(ring)
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
	f.address = ceph.Address{Type: 2, Nonce: 31, Endpoint: endpoint}
	options.Listener = bound
	f.bound = bound
	if options.Addresses == nil {
		options.Addresses = []ceph.Address{{Type: 2, Nonce: 31, Endpoint: endpoint}}
	}
	l, err := d.Listen(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	f.listener = l
	return f
}

func (f *listenerFixture) osd(t *testing.T, c daemontest.OSDPeerConfig) (*daemontest.OSDPeer, error) {
	t.Helper()
	if c.SecretID == 0 {
		c.SecretID = 6
	}
	if c.GlobalID == 0 {
		c.GlobalID = 777
	}
	if c.RingKey.Type() == 0 {
		c.RingKey = f.ring
	}
	if c.Target == (ceph.Address{}) {
		c.Target = f.address
	}
	return daemontest.DialOSDPeer(t, f.listener.State().Bound.String(), c)
}

func allowAll(context.Context, presence.PeerIdentity) error { return nil }

func TestMgrListenerRefusesEveryPeerWithoutAnAuthorizeHook(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{})
	if _, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 2}); err == nil {
		t.Fatal("peer admitted without an Authorize hook")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	refusal, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !refusal.Refused || refusal.Stage != "authorization" || !errors.Is(refusal.Err, presence.ErrPeerDenied) || refusal.Entity != "osd.2" {
		t.Fatal("refusal", refusal, err)
	}
	if s := f.listener.State(); s.Accepted != 0 || s.Peers != 0 || s.Refused != 1 {
		t.Fatal("state", s)
	}
}

func TestMgrListenerPublishesIdentifiedPeersAndDeliversOwnedMessages(t *testing.T) {
	for _, mode := range []messenger.ConnectionMode{messenger.SecureMode, messenger.CRCMode} {
		var seen []presence.PeerIdentity
		var mu sync.Mutex
		f := newListenerFixture(t, presence.ListenerOptions{ConnectionMode: mode, Authorize: func(_ context.Context, id presence.PeerIdentity) error {
			mu.Lock()
			seen = append(seen, id)
			mu.Unlock()
			return nil
		}})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		osd, err := f.osd(t, daemontest.OSDPeerConfig{Mode: mode, Osd: 2})
		if err != nil {
			t.Fatal(err)
		}
		if osd.Gid != 777 {
			t.Fatal("AUTH_DONE global ID", osd.Gid)
		}
		d := wire.NewDecoder(osd.Server.Segments[0])
		addresses := codec.DecodeAddresses(d)
		if len(addresses) != 1 || addresses[0] != f.address || d.U64() != 4242 || d.U64() != 1 {
			t.Fatal("SERVER_IDENT identity", addresses)
		}
		peer, err := f.listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		id := peer.Identity()
		if id.Generation != 1 || id.Entity != "osd.2" || id.GlobalID != 777 || id.SecretID != 6 || id.MgrGlobalID != 4242 ||
			id.PeerID != 2 || id.Caps != (presence.PeerCaps{Text: "allow profile osd"}) || id.ConnectionMode != mode ||
			id.Features != policy.MgrOSDPeerFeatures || len(id.Addresses) != 1 || id.Remote.Addr() != netip.MustParseAddr("127.0.0.1") {
			t.Fatalf("identity %+v", id)
		}
		mu.Lock()
		if len(seen) != 1 || seen[0].Generation != 0 || seen[0].Entity != "osd.2" ||
			seen[0].Remote != id.Remote || id.Remote != osd.Conn.LocalAddr().(*net.TCPAddr).AddrPort() {
			t.Fatal("authorize input", seen)
		}
		mu.Unlock()
		front := []byte("raw only")
		osd.Send(t, 1, rawOnlyType, front)
		m, err := peer.Next(ctx)
		if err != nil || m.Type != rawOnlyType || m.Sequence != 1 || string(m.Front) != "raw only" || m.Open != nil {
			t.Fatal("inbound message", m, err)
		}
		m.Front[0] = 'x'
		// A canceled wait consumes nothing; the next message still arrives.
		short, stop := context.WithCancel(ctx)
		stop()
		if _, err := peer.Next(short); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled Next", err)
		}
		osd.Send(t, 2, 0x701, nil)
		if m, err := peer.Next(ctx); err != nil || m.Type != 0x701 {
			t.Fatal("second message", m, err)
		}
		// A type the initiating side matches to its requests (here a MGR
		// command reply) is delivered like any other message.
		osd.Send(t, 3, ceph.MgrCommandReplyMessage, []byte("reply"))
		if m, err := peer.Next(ctx); err != nil || m.Type != ceph.MgrCommandReplyMessage || string(m.Front) != "reply" {
			t.Fatal("reply-typed message", m, err)
		}
		// The peer's loss ends the session, after which a reconnection is a
		// new session with a new generation.
		_ = osd.Conn.Close()
		select {
		case <-peer.Done():
		case <-ctx.Done():
			t.Fatal("peer loss not observed")
		}
		if _, err := peer.Next(ctx); err == nil {
			t.Fatal("Next after loss")
		}
		again, err := f.osd(t, daemontest.OSDPeerConfig{Mode: mode, Osd: 2})
		if err != nil {
			t.Fatal(err)
		}
		second, err := f.listener.Accept(ctx)
		if err != nil || second.Identity().Generation != 2 || second == peer {
			t.Fatal("reconnection", err)
		}
		_ = again.Conn.Close()
		cancel()
	}
}

func TestMgrListenerRefusalsAreRecordedWithoutPublication(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	other := f.address
	other.Nonce++
	wrong := daemontest.AcceptKey(0x44)
	for name, c := range map[string]daemontest.OSDPeerConfig{
		"unknown secret ID": {Osd: 1, SecretID: 99},
		"wrong ring key":    {Osd: 1, RingKey: wrong},
		"other target":      {Osd: 1, Target: other},
		"CRC to secure":     {Osd: 1, Mode: messenger.CRCMode},
	} {
		before := f.listener.State()
		if _, err := f.osd(t, c); err == nil {
			t.Fatal(name, "admitted")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		refusal, err := f.listener.WaitRefusal(ctx, before.Refused+before.Failed)
		cancel()
		if err != nil || !refusal.Refused {
			t.Fatal(name, refusal, err)
		}
		t.Logf("%s: %s %s", name, refusal.Stage, refusal.Reason)
	}
	if s := f.listener.State(); s.Accepted != 0 || s.Peers != 0 || s.Refused != 4 {
		t.Fatal("state", s)
	}
}

func TestMgrListenerBoundsHandshakesAndIsolatesSlowPeers(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxHandshakes: 2, HandshakeTimeout: 500 * time.Millisecond})
	// Two stalled connections hold both handshake slots; a third connection
	// is closed at once, and both stalled ones end at the deadline.
	var stalled []*daemontest.OSDPeer
	for range 2 {
		o, err := f.osd(t, daemontest.OSDPeerConfig{StopAfter: "connect"})
		if err != nil {
			t.Fatal(err)
		}
		stalled = append(stalled, o)
	}
	waitListener(t, f.listener, func(s presence.ListenerState) bool { return s.Handshakes == 2 })
	if _, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 1}); err == nil {
		t.Fatal("handshake beyond the limit admitted")
	}
	s := waitListener(t, f.listener, func(s presence.ListenerState) bool { return s.Handshakes == 0 && s.Failed == 2 })
	if s.Refused != 1 || s.Recent[0].Stage != "admission" {
		t.Fatal("handshake limit refusal", s.Recent)
	}
	for _, o := range stalled {
		_ = o.Conn.Close()
	}
	// One stalled peer does not delay another peer's admission.
	slow, _ := f.osd(t, daemontest.OSDPeerConfig{StopAfter: "connect"})
	defer cleanuptest.Close(slow.Conn)
	start := time.Now()
	osd, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 1})
	if err != nil || time.Since(start) > 400*time.Millisecond {
		t.Fatal("admission waited for a slow peer", err, time.Since(start))
	}
	_ = osd.Conn.Close()
}

func waitListener(t *testing.T, l presence.Listener, ok func(presence.ListenerState) bool) presence.ListenerState {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s := l.State()
		if ok(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("listener state did not settle: %+v", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMgrPeerOverflowFailsAfterDraining(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxBufferedMessages: 2})
	osd, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(osd.Conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peer, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 3; seq++ {
		osd.Send(t, seq, rawOnlyType, []byte{byte(seq)})
	}
	<-peer.Done()
	for want := byte(1); want <= 2; want++ {
		if m, err := peer.Next(ctx); err != nil || m.Front[0] != want {
			t.Fatal("drained message", m, err)
		}
	}
	if _, err := peer.Next(ctx); !errors.Is(err, presence.ErrPeerOverflow) {
		t.Fatal("overflow cause", err)
	}
}

func TestMgrListenerCloseReleasesEveryWorkerAndWaiter(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, HandshakeTimeout: 10 * time.Second})
	osd, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 1})
	if err != nil {
		t.Fatal(err)
	}
	stalled, _ := f.osd(t, daemontest.OSDPeerConfig{StopAfter: "connect"})
	ctx := context.Background()
	peer, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 2})
	if err != nil {
		t.Fatal(err)
	}
	waitListener(t, f.listener, func(s presence.ListenerState) bool { return s.Pending == 1 && s.Handshakes == 1 })
	waits := make(chan error, 2)
	next, accept := newWaitContext(ctx), newWaitContext(ctx)
	go func() { _, err := peer.Next(next); waits <- err }()
	next.wait(t)
	// A blocked Accept needs its own empty queue. Keep the second peer pending.
	empty := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	go func() { _, err := empty.listener.Accept(accept); waits <- err }()
	accept.wait(t)
	_ = empty.listener.Close()
	_ = empty.daemon.Close()
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = f.listener.Close() }()
	}
	for range 2 {
		select {
		case err := <-waits:
			if !errors.Is(err, messenger.ErrClosed) {
				t.Fatal("waiter cause", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("waiter not released by Close")
		}
	}
	for _, c := range []*daemontest.OSDPeer{osd, stalled, pending} {
		_ = c.Conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := io.ReadAll(c.Conn); err != nil {
			_ = c.Conn.Close()
			t.Fatal("peer socket not closed by Close", err)
		}
		_ = c.Conn.Close()
	}
	wg.Wait()
	if _, err := net.Dial("tcp", f.listener.State().Bound.String()); err == nil {
		t.Fatal("listener socket still accepts")
	}
	_ = f.daemon.Close()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+2 {
		t.Fatalf("goroutines %d after Close, %d before", n, before)
	}
}

func TestMgrDaemonCloseClosesItsListeners(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	_ = f.daemon.Close()
	if s := f.listener.State(); !s.Closed {
		t.Fatal("listener survived its daemon", s)
	}
	if _, err := f.listener.Accept(context.Background()); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("Accept after daemon Close", err)
	}
	bound, _ := net.Listen("tcp", "127.0.0.1:0")
	if _, err := f.daemon.Listen(presence.ListenerOptions{Listener: bound, Addresses: []ceph.Address{{Type: 2, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}}); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("Listen on a closed daemon", err)
	}
}

// TestMgrDaemonFatalMonCauseClosesItsListeners ends the daemon with a fatal
// cause of its established MON session (a MonMap of another cluster): the
// daemon's failure must close its listeners as Close does.
func TestMgrDaemonFatalMonCauseClosesItsListeners(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	mon := f.mon.Next(t)
	if err := mon.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(20, [16]byte{2}, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 2, 0)}); err != nil {
		t.Fatal(err)
	}
	state := waitDaemon(t, f.daemon, func(s State) bool { return s.Err != nil })
	if !isFSIDMismatch(state.Err) {
		t.Fatal("daemon cause", state.Err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !f.listener.State().Closed && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if s := f.listener.State(); !s.Closed {
		t.Fatal("listener survived its daemon's failure", s)
	}
	if _, err := f.listener.Accept(context.Background()); err == nil {
		t.Fatal("Accept after the daemon failed")
	}
}

func TestMgrListenerValidatesItsOptions(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	endpoint := netip.MustParseAddrPort("127.0.0.1:1")
	for name, change := range map[string]func(*presence.ListenerOptions){
		"no addresses": func(o *presence.ListenerOptions) { o.Addresses = nil },
		"msgr1 address": func(o *presence.ListenerOptions) {
			o.Addresses = []ceph.Address{{Type: 1, Endpoint: endpoint}}
		},
		"no endpoint": func(o *presence.ListenerOptions) { o.Addresses = []ceph.Address{{Type: 2}} },
		"mode":        func(o *presence.ListenerOptions) { o.ConnectionMode = 9 },
		"handshakes":  func(o *presence.ListenerOptions) { o.MaxHandshakes = 2000 },
		"pending":     func(o *presence.ListenerOptions) { o.MaxPeers, o.MaxPendingPeers = 2, 3 },
		"keepalive":   func(o *presence.ListenerOptions) { o.KeepaliveInterval, o.KeepaliveTimeout = time.Second, time.Second },
		"frame":       func(o *presence.ListenerOptions) { o.MaxFrameSize = 100 },
	} {
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options := presence.ListenerOptions{Listener: bound, Addresses: []ceph.Address{{Type: 2, Endpoint: endpoint}}}
		change(&options)
		if l, err := f.daemon.Listen(options); err == nil {
			_ = l.Close()
			t.Fatal(name, "accepted")
		}
		if _, err := net.Dial("tcp", bound.Addr().String()); err == nil {
			t.Fatal(name, "left the refused listener open")
		}
	}
	if _, err := f.daemon.Listen(presence.ListenerOptions{}); err == nil {
		t.Fatal("accepted no listener")
	}
}

func TestMgrListenerRefusesPeersBeyondItsLimitsBeforeServerIdent(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxPeers: 2, MaxPendingPeers: 1})
	first, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(first.Conn)
	if _, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 2}); err == nil {
		t.Fatal("a peer beyond MaxPendingPeers got SERVER_IDENT")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	refusal, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || refusal.Stage != "authorization" || !errors.Is(refusal.Err, presence.ErrPeerLimit) {
		t.Fatal("pending limit", refusal, err)
	}
	if _, err := f.listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	second, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 2})
	if err != nil {
		t.Fatal("a slot freed by Accept", err)
	}
	defer cleanuptest.Close(second.Conn)
	if _, err := f.listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	// Two published sessions fill MaxPeers.
	if _, err := f.osd(t, daemontest.OSDPeerConfig{Osd: 3}); err == nil {
		t.Fatal("a peer beyond MaxPeers got SERVER_IDENT")
	}
	// The peer sees the refusal before the listener records it, so read
	// the record before reading State.
	if refusal, err := f.listener.WaitRefusal(ctx, refusal.Sequence); err != nil || refusal.Stage != "authorization" || !errors.Is(refusal.Err, presence.ErrPeerLimit) {
		t.Fatal("peer limit", refusal, err)
	}
	if s := f.listener.State(); s.Peers != 2 || s.Accepted != 2 || s.Refused != 2 {
		t.Fatal("state", s)
	}
}

// acceptRecorder reports the first Accept call of the listener it wraps.
type acceptRecorder struct {
	net.Listener
	once  sync.Once
	first func()
}

func (r *acceptRecorder) Accept() (net.Conn, error) {
	r.once.Do(r.first)
	return r.Listener.Accept()
}

// TestMgrListenerWorkerIsAccountedWhenPublished closes the daemon right
// after Listen published the listener and before Listen returned. The
// daemon's Close finds the listener, so it must also wait for that
// listener's accept worker: the worker runs before Close returns, never
// after.
func TestMgrListenerWorkerIsAccountedWhenPublished(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	hooks := &daemon.Hooks{}
	d, err := Dial(daemon.WithHooks(context.Background(), hooks), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	var closeReturned atomic.Bool
	hooks.AfterListenerPublished = func(any) {
		_ = d.Close()
		closeReturned.Store(true)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan bool, 1)
	recorder := &acceptRecorder{Listener: bound, first: func() { accepted <- closeReturned.Load() }}
	l, err := d.Listen(presence.ListenerOptions{Listener: recorder, Addresses: []ceph.Address{{Type: 2, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case afterClose := <-accepted:
		if afterClose {
			t.Fatal("the accept worker started after the daemon's Close returned")
		}
	default:
		t.Fatal("the daemon's Close returned before the listener's accept worker ran")
	}
	if s := l.State(); !s.Closed {
		t.Fatal("listener survived its daemon", s)
	}
}

// rawOnlyType is a message type the peer delivers raw only (no MGR daemon
// message has it).
const rawOnlyType = 0x7f0

type waitContext struct {
	context.Context
	ready chan struct{}
	calls int
}

func newWaitContext(ctx context.Context) *waitContext {
	return &waitContext{Context: ctx, ready: make(chan struct{})}
}

// Next and Accept obtain Done for the dequeue check and again in the wait select.
func (c *waitContext) Done() <-chan struct{} {
	c.calls++
	if c.calls == 2 {
		close(c.ready)
	}
	return c.Context.Done()
}
func (c *waitContext) wait(t *testing.T) {
	t.Helper()
	select {
	case <-c.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("waiter did not reach its select")
	}
}
