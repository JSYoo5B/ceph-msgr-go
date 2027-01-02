package mds

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

// pausedHook is an AuthorizePeer hook that holds its first call until
// release is closed; entered is closed when that call begins.
type pausedHook struct {
	once             sync.Once
	entered, release chan struct{}
}

func newPausedHook() *pausedHook {
	return &pausedHook{entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *pausedHook) authorize(ctx context.Context, _ PeerIdentity) error {
	first := false
	h.once.Do(func() { first = true })
	if first {
		close(h.entered)
		select {
		case <-h.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (h *pausedHook) reached(t *testing.T, what string) {
	t.Helper()
	select {
	case <-h.entered:
	case <-daemontest.Bounded(t).Done():
		t.Fatal(what, "did not reach AuthorizePeer")
	}
}

// startPausedDialer starts mds.b (name 1), which dials, with edit applied
// and AuthorizePeer held by the returned hook.
func startPausedDialer(t *testing.T, edit func(*MessengerOptions)) (*mdsNode, *pausedHook) {
	t.Helper()
	h := newPausedHook()
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unused := daemontest.UnusedAddress(t, 77)
	b := startMDSNode(t, "b", 51, []ceph.Address{{Type: 2, Nonce: unused.Nonce, Endpoint: unused.Endpoint}}, bound, func(o *MessengerOptions) {
		o.AuthorizePeer = h.authorize
		if edit != nil {
			edit(o)
		}
	})
	if err := b.daemon.SetMessengerName(1); err != nil {
		t.Fatal(err)
	}
	return b, h
}

// Concurrent DialPeer calls for one address converge on its one link and
// share its one slot: with MaxPeers=1 every caller gets the one peer and
// its link stays open, whichever caller publishes it.
func TestMDSConcurrentDialPeersShareOneSlot(t *testing.T) {
	const callers = 16
	for round := range 10 {
		bound, aAddresses := listenMDS(t, 31)
		startMDSNode(t, "a", 50, aAddresses, bound, nil)
		b, hook := startPausedDialer(t, func(o *MessengerOptions) { o.MaxPeers = 1 })
		type result struct {
			peer *Peer
			err  error
		}
		results := make(chan result, callers+1)
		dial := func() {
			p, err := b.messenger.DialPeer(daemontest.Bounded(t), aAddresses)
			results <- result{p, err}
		}
		go dial()
		hook.reached(t, "the first DialPeer")
		if !b.messenger.peerLinks.Live(slices.Clone(aAddresses)) {
			t.Fatal("the link being established is not live")
		}
		for range callers {
			go dial()
		}
		close(hook.release)
		var first *Peer
		for range callers + 1 {
			var r result
			select {
			case r = <-results:
			case <-daemontest.Bounded(t).Done():
				t.Fatalf("round %d: a DialPeer did not return", round)
			}
			if r.err != nil {
				t.Fatalf("round %d: %v", round, r.err)
			}
			if first == nil {
				first = r.peer
			} else if r.peer != first {
				t.Fatalf("round %d: two peers for one address", round)
			}
		}
		if first.Err() != nil {
			t.Fatalf("round %d: the shared peer closed: %v", round, first.Err())
		}
		if s := b.messenger.State(); s.Peers != 1 {
			t.Fatalf("round %d: state %+v", round, s)
		}
	}
}

// DialPeer calls for a peer whose incoming session is being accepted
// converge on the link that handshake installs, and may adopt it before
// the handshake publishes it. AcceptPeer still returns that same peer, and
// nothing is refused.
func TestMDSAcceptPeerReturnsPeerAdoptedByDialPeer(t *testing.T) {
	const callers = 32
	for round := range 10 {
		bound, aAddresses := listenMDS(t, 31)
		listener := &daemontest.PausingListener{Listener: bound, Entered: make(chan struct{}), Resume: make(chan struct{})}
		a := startMDSNode(t, "a", 50, aAddresses, listener, nil)
		bBound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		unused := daemontest.UnusedAddress(t, 77)
		bAddresses := []ceph.Address{{Type: 2, Nonce: unused.Nonce, Endpoint: unused.Endpoint}}
		b := startMDSNode(t, "b", 51, bAddresses, bBound, nil)
		dialed := make(chan error, 1)
		go func() {
			_, err := b.messenger.DialPeer(daemontest.Bounded(t), aAddresses)
			dialed <- err
		}()
		select {
		case <-listener.Entered:
		case <-daemontest.Bounded(t).Done():
			t.Fatal("the incoming handshake did not complete")
		}
		type result struct {
			peer *Peer
			err  error
		}
		results := make(chan result, callers)
		for range callers {
			go func() {
				p, err := a.messenger.DialPeer(daemontest.Bounded(t), bAddresses)
				results <- result{p, err}
			}()
		}
		close(listener.Resume)
		var first *Peer
		for range callers {
			var r result
			select {
			case r = <-results:
			case <-daemontest.Bounded(t).Done():
				t.Fatalf("round %d: a DialPeer did not return", round)
			}
			if r.err != nil {
				t.Fatalf("round %d: DialPeer: %v", round, r.err)
			}
			if first == nil {
				first = r.peer
			} else if r.peer != first {
				t.Fatalf("round %d: two peers for one link", round)
			}
		}
		accepted, err := a.messenger.AcceptPeer(daemontest.Bounded(t))
		if err != nil {
			t.Fatalf("round %d: AcceptPeer: %v %+v", round, err, a.messenger.State())
		}
		if accepted != first {
			t.Fatalf("round %d: AcceptPeer returned another peer", round)
		}
		select {
		case err := <-dialed:
			if err != nil {
				t.Fatalf("round %d: mds.b DialPeer: %v", round, err)
			}
		case <-daemontest.Bounded(t).Done():
			t.Fatalf("round %d: mds.b DialPeer did not return", round)
		}
		if s := a.messenger.State(); s.Accepted != 1 || s.Peers != 1 || s.PendingPeers != 0 || s.Refused != 0 || s.Failed != 0 || first.Err() != nil {
			t.Fatalf("round %d: state %+v, peer %v", round, s, first.Err())
		}
	}
}

// A DialPeer whose CLIENT_IDENT presented the messenger name changed while
// it was admitted is closed, not returned, also when the name was changed
// away and back: the next session presents the current name.
func TestMDSRenameEndsAnOutgoingEstablishment(t *testing.T) {
	for name, renames := range map[string][]uint64{"changed": {2}, "away and back": {2, 1}} {
		t.Run(name, func(t *testing.T) { testRenameEndsAnOutgoingEstablishment(t, renames) })
	}
}

func testRenameEndsAnOutgoingEstablishment(t *testing.T, renames []uint64) {
	bound, aAddresses := listenMDS(t, 31)
	a := startMDSNode(t, "a", 50, aAddresses, bound, nil)
	b, hook := startPausedDialer(t, nil)
	dialed := make(chan error, 1)
	go func() {
		_, err := b.messenger.DialPeer(daemontest.Bounded(t), aAddresses)
		dialed <- err
	}()
	hook.reached(t, "DialPeer")
	for _, name := range renames {
		if err := b.daemon.SetMessengerName(name); err != nil {
			t.Fatal(err)
		}
	}
	close(hook.release)
	select {
	case err := <-dialed:
		if !errors.Is(err, ErrMessengerRenamed) {
			t.Fatal("DialPeer across a rename", err)
		}
	case <-daemontest.Bounded(t).Done():
		t.Fatal("DialPeer did not return")
	}
	if s := b.messenger.State(); s.Peers != 0 {
		t.Fatalf("a renamed session was kept: %+v", s)
	}
	// mds.b saw SERVER_IDENT before mds.a installed the session it admitted;
	// until then mds.a is replacing that session and answers another
	// CLIENT_IDENT from mds.b with WAIT, which DialPeer returns.
	acceptedSessions(t, a.messenger, 1)
	client, err := b.messenger.DialPeer(daemontest.Bounded(t), aAddresses)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Send(daemontest.Bounded(t), client.Identity().Generation, findIno(1, 1)); err != nil {
		t.Fatal(err)
	}
	server, err := a.messenger.AcceptPeer(daemontest.Bounded(t))
	if err != nil {
		t.Fatal(err)
	}
	in := nextPeer(t, server)
	if in.Content == nil || in.Content.FindIno.Ino != 1 || in.Identity.PeerName != renames[len(renames)-1] {
		t.Fatalf("message after the rename %+v from %+v", in.Content, in.Identity)
	}
}

// acceptedSessions blocks until n has finished accepting want sessions.
func acceptedSessions(t *testing.T, n *Messenger, want uint64) {
	t.Helper()
	ctx := daemontest.Bounded(t)
	for {
		n.mu.Lock()
		accepted, changed := n.accepted, n.changed
		n.mu.Unlock()
		if accepted >= want {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("accepted sessions: %+v", n.State())
		}
	}
}

// An accepted session whose SERVER_IDENT presented the messenger name
// changed while it was authorized is closed and recorded, never returned
// by AcceptPeer, also when the name was changed away and back.
func TestMDSRenameEndsAnAcceptedEstablishment(t *testing.T) {
	for name, renames := range map[string][]uint64{"changed": {2}, "away and back": {2, 1}} {
		t.Run(name, func(t *testing.T) { testRenameEndsAnAcceptedEstablishment(t, renames) })
	}
}

func testRenameEndsAnAcceptedEstablishment(t *testing.T, renames []uint64) {
	hook := newPausedHook()
	bound, aAddresses := listenMDS(t, 31)
	a := startMDSNode(t, "a", 50, aAddresses, bound, func(o *MessengerOptions) { o.AuthorizePeer = hook.authorize })
	if err := a.daemon.SetMessengerName(1); err != nil {
		t.Fatal(err)
	}
	bBound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	unused := daemontest.UnusedAddress(t, 77)
	b := startMDSNode(t, "b", 51, []ceph.Address{{Type: 2, Nonce: unused.Nonce, Endpoint: unused.Endpoint}}, bBound, nil)
	dialCtx := daemontest.Bounded(t)
	go func() { _, _ = b.messenger.DialPeer(dialCtx, aAddresses) }()
	hook.reached(t, "the accepted handshake")
	for _, name := range renames {
		if err := a.daemon.SetMessengerName(name); err != nil {
			t.Fatal(err)
		}
	}
	current := a.daemon.role.naming.Load()
	close(hook.release)
	ctx := daemontest.Bounded(t)
	r, err := a.messenger.WaitRefusal(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stage != "admission" || !errors.Is(r.Err, ErrMessengerRenamed) {
		t.Fatalf("refusal %+v", r)
	}
	// mds.b's session may begin again under the new name; nothing that
	// presented the earlier one is returned.
	for range stateAfterHandshakes(t, ctx, a.messenger).PendingPeers {
		p, err := a.messenger.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if id := p.link.Identity(); id.Name != current.name || id.NameEpoch != current.epoch {
			t.Fatalf("AcceptPeer returned a session presenting name %d epoch %d, not %+v", id.Name, id.NameEpoch, *current)
		}
	}
}

// A rename callback that runs late, after a newer rename and a session
// published under it, closes nothing of the newer name: renamed reads the
// current epoch under the publication lock.
func TestMDSDelayedRenameKeepsANewerSession(t *testing.T) {
	bound, aAddresses := listenMDS(t, 31)
	startMDSNode(t, "a", 50, aAddresses, bound, nil)
	bBound, bAddresses := listenMDS(t, 32)
	b := startMDSNode(t, "b", 51, bAddresses, bBound, nil)
	held, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	mdsRenameHook = func() {
		// Only the first rename's callback is held; later ones run.
		if first.CompareAndSwap(false, true) {
			close(held)
			<-release
		}
	}
	t.Cleanup(func() { mdsRenameHook = nil })
	renamed := make(chan error, 1)
	go func() { renamed <- b.daemon.SetMessengerName(2) }()
	select {
	case <-held:
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the first rename did not reach renamed")
	}
	if err := b.daemon.SetMessengerName(3); err != nil {
		t.Fatal(err)
	}
	p, err := b.messenger.DialPeer(daemontest.Bounded(t), aAddresses)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-renamed:
		if err != nil {
			t.Fatal(err)
		}
	case <-daemontest.Bounded(t).Done():
		t.Fatal("the first rename did not return")
	}
	select {
	case <-p.Done():
		t.Fatalf("a session of the current name was closed: %v", p.Err())
	default:
	}
	if id := p.link.Identity(); id.Name != 3 {
		t.Fatalf("session identity %+v", id)
	}
}

// The lower nonce wins the crossed dial. Hold its incoming claim while
// the outgoing dial to a silent socket returns cancellation.
func TestMDSCanceledDialTakeover(t *testing.T) {
	for _, end := range []string{"rename", "close"} {
		t.Run(end, func(t *testing.T) {
			ctx := daemontest.Bounded(t)
			silent, target := listenMDS(t, 1)
			defer cleanuptest.Close(silent)
			bound, addresses := listenMDS(t, 2)
			gate := &daemontest.PausingListener{Listener: bound, Entered: make(chan struct{}), Resume: make(chan struct{})}
			a := startMDSNode(t, "a", 50, addresses, gate, func(o *MessengerOptions) { o.MaxPeers = 1 })
			other, _ := listenMDS(t, 3)
			b := startMDSNode(t, "b", 51, target, other, nil)
			resume := sync.OnceFunc(func() { close(gate.Resume) })
			defer resume()
			dial, cancel := context.WithCancel(ctx)
			defer cancel()
			result := make(chan error, 1)
			go func() { _, err := a.messenger.DialPeer(dial, target); result <- err }()
			deadline, _ := ctx.Deadline()
			if err := silent.(*net.TCPListener).SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			conn, err := silent.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(conn)
			if _, err := b.messenger.DialPeer(ctx, addresses); err != nil {
				t.Fatal(err)
			}
			select {
			case <-gate.Entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			select {
			case err := <-result:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			resume()
			n := a.messenger
			if s := stateAfterHandshakes(t, ctx, n); s.Peers != 1 || s.Continued != 1 || s.PendingPeers != 0 {
				t.Fatalf("takeover: %+v", s)
			}
			if _, err := n.DialPeer(ctx, addresses); !errors.Is(err, ErrSessionLimit) {
				t.Fatal("second peer", err)
			}
			p, err := n.DialPeer(ctx, target)
			if err != nil || p.Err() != nil {
				t.Fatal("retained peer", err)
			}
			if end == "rename" {
				if err := a.daemon.SetMessengerName(0); err != nil {
					t.Fatal(err)
				}
			} else if err := n.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-p.Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if end == "rename" && !errors.Is(p.Err(), ErrMessengerRenamed) {
				t.Fatal(p.Err())
			}
		})
	}
}

func TestMDSDialReservesOnlyOpenCapacity(t *testing.T) {
	ctx := daemontest.Bounded(t)
	bound, addresses := listenMDS(t, 31)
	n := startMDSNode(t, "a", 50, addresses, bound, func(o *MessengerOptions) { o.MaxPeers = 2; o.MaxPendingPeers = 1 }).messenger
	other, peer := listenMDS(t, 77)
	b := startMDSNode(t, "b", 51, peer, other, nil).messenger
	silent, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(silent)
	target := []ceph.Address{{Type: 2, Nonce: 99, Endpoint: silent.Addr().(*net.TCPAddr).AddrPort()}}
	dial, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); _, _ = n.DialPeer(dial, target) }()
	deadline, _ := ctx.Deadline()
	if err := silent.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	conn, err := silent.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(conn)
	if _, err := b.DialPeer(ctx, addresses); err != nil {
		t.Fatal("incoming peer", err, n.State())
	}
	if _, err := n.AcceptPeer(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := n.DialPeer(ctx, addresses); !errors.Is(err, ErrSessionLimit) {
		t.Fatal("third peer", err)
	}
	cancel()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
