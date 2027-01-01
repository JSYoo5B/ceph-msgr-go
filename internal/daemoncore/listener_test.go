package daemoncore

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// closeRecorder reports whether the listener it wraps was closed.
type closeRecorder struct {
	net.Listener
	closed bool
}

func (c *closeRecorder) Close() error { c.closed = true; return c.Listener.Close() }

// TestListenRefusesMissingHostAndRoleCallbacks gives Listen a host or role
// without one of its mandatory callbacks, and a host whose Acceptor returns
// no publish function: each call returns an error and closes the bound
// listener instead of panicking now or in its worker.
func TestListenRefusesMissingHostAndRoleCallbacks(t *testing.T) {
	host := func() ListenerHost {
		return ListenerHost{
			Verifier:          func(uint8, messenger.ConnectionMode) messenger.Verifier { return nil },
			GlobalSeq:         func() uint64 { return 1 },
			KeepaliveInterval: time.Second, KeepaliveTimeout: 2 * time.Second, MaxFrameSize: 1 << 20,
			Acceptor: func(func(), func(error), func() error) (func() bool, func()) {
				t.Fatal("Acceptor called")
				return nil, nil
			},
		}
	}
	role := func() ListenerRole { return ListenerRole{ServerID: func() uint64 { return 1 }} }
	cases := map[string]func(*ListenerHost, *ListenerRole){
		"Verifier":  func(h *ListenerHost, _ *ListenerRole) { h.Verifier = nil },
		"GlobalSeq": func(h *ListenerHost, _ *ListenerRole) { h.GlobalSeq = nil },
		"Acceptor":  func(h *ListenerHost, _ *ListenerRole) { h.Acceptor = nil },
		"ServerID":  func(_ *ListenerHost, r *ListenerRole) { r.ServerID = nil },
		"publish": func(h *ListenerHost, _ *ListenerRole) {
			h.Acceptor = func(func(), func(error), func() error) (func() bool, func()) { return nil, func() {} }
		},
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			bound, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			recorder := &closeRecorder{Listener: bound}
			h, r := host(), role()
			edit(&h, &r)
			endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
			l, err := Listen(h, presence.ListenerOptions{Listener: recorder, ConnectionMode: messenger.SecureMode, Addresses: []ceph.Address{{Type: 2, Endpoint: endpoint}}}, r)
			if err == nil || l != nil || !recorder.closed {
				t.Fatal(l, err, recorder.closed)
			}
		})
	}
}
func TestMgrListenerCanceledWaitsConsumeNothing(t *testing.T) {
	l := NewCommandListener(presence.ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}).l
	t.Cleanup(func() { _ = l.Close() })
	p := &presence.Peer{}
	l.pending = []*presence.Peer{p}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.Accept(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("Accept", err)
	}
	if got, err := l.Accept(context.Background()); err != nil || got != p {
		t.Fatal("the queued peer was consumed", got, err)
	}
}
func TestMgrListenerCanceledContendedWaitsConsumeNothing(t *testing.T) {
	l := NewCommandListener(presence.ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}).l
	t.Cleanup(func() { _ = l.Close() })
	p := &presence.Peer{}
	err := clienttest.ContendedCancel(t, &l.mu, func(ctx context.Context) error {
		_, err := l.Accept(ctx)
		return err
	}, func() {
		l.pending = append(l.pending, p)
		l.signal()
	})
	if !errors.Is(err, context.Canceled) || len(l.pending) != 1 {
		t.Fatal("Accept consumed a peer published after cancellation", err, l.pending)
	}
}

func TestServeReportsOnlyNewFailures(t *testing.T) {
	for _, closed := range []bool{true, false} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		var failure, reported error
		var wg sync.WaitGroup
		wg.Add(1)
		var log AdmissionLog
		log.Serve(Loop{Listener: listener, Closed: &closed, Failure: &failure, Mu: &sync.Mutex{}, Workers: &wg, Signal: func() {}, Cancel: func() {}, OnFailure: func(err error) { reported = err }})
		if closed && (failure != nil || reported != nil) || !closed && (!errors.Is(failure, net.ErrClosed) || reported != failure) {
			t.Fatalf("closed=%v failure=%v reported=%v", closed, failure, reported)
		}
	}
}

func TestBufferedByteBounds(t *testing.T) {
	for _, n := range []int{1023, 1024, 1 << 30, 1<<30 + 1} {
		b := Bounds{Bytes: &n, Frame: new(uint32), Handshake: new(time.Duration), Interval: new(time.Duration), Timeout: new(time.Duration), Handshakes: new(int), Peers: new(int), Pending: new(int)}
		err := b.Resolve(Options{MaxFrameSize: 4096, KeepaliveInterval: time.Second, KeepaliveTimeout: 2 * time.Second})
		if (err == nil) != (n >= 1024 && n <= 1<<30) {
			t.Fatal(n, err)
		}
	}
}
