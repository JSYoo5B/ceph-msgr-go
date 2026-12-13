package presence

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// rawOnlyType is a message type the peer delivers raw only (no MGR daemon
// message has it).
const rawOnlyType = 0x7f0

// TestMgrListenerCanceledWaitsConsumeNothing calls Accept with a peer
// queued and Next with a message queued, each with a canceled context.
func TestMgrListenerCanceledWaitsConsumeNothing(t *testing.T) {
	l := &Listener{changed: make(chan struct{}), options: ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}}
	p := &Peer{listener: l, changed: make(chan struct{})}
	l.pending = []*Peer{p}
	if err := p.enqueue(message.Message{Type: rawOnlyType, Front: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.Accept(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("Accept", err)
	}
	if _, err := p.Next(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("Next", err)
	}
	if got, err := l.Accept(context.Background()); err != nil || got != p {
		t.Fatal("the queued peer was consumed", got, err)
	}
	if m, err := p.Next(context.Background()); err != nil || m.Type != rawOnlyType {
		t.Fatal("the queued message was consumed", m, err)
	}
}

// TestMgrPeerQueuesNothingAfterItsTerminalCause delivers a message after
// the session's close callback recorded its cause, as a reader still
// holding a message when the session fails does: Next must keep returning
// the cause, with nothing delivered after it.
func TestMgrPeerQueuesNothingAfterItsTerminalCause(t *testing.T) {
	l := &Listener{options: ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}}
	p := &Peer{listener: l, changed: make(chan struct{})}
	cause := errors.New("test transport loss")
	p.closed(cause)
	if _, err := p.Next(context.Background()); !errors.Is(err, cause) {
		t.Fatal("Next before the late message", err)
	}
	if err := p.enqueue(message.Message{Type: rawOnlyType, Front: []byte{1}}); !errors.Is(err, cause) {
		t.Fatal("a message was queued after the terminal cause", err)
	}
	if _, err := p.Next(context.Background()); !errors.Is(err, cause) {
		t.Fatal("Next after the late message", err)
	}
}

// TestMgrListenerCanceledContendedWaitsConsumeNothing cancels Accept and
// Next after they sampled a live context but before they acquired their
// queue lock, and publishes a peer and a message under that lock. Neither
// existed before cancellation, so each call must return the context error
// and leave it queued.
func TestMgrListenerCanceledContendedWaitsConsumeNothing(t *testing.T) {
	l := &Listener{changed: make(chan struct{}), options: ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}}
	p := &Peer{listener: l, changed: make(chan struct{})}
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
	err = clienttest.ContendedCancel(t, &p.mu, func(ctx context.Context) error {
		_, err := p.Next(ctx)
		return err
	}, func() {
		p.queue = append(p.queue, InboundMessage{Type: rawOnlyType, Front: []byte{1}})
		p.sizes = append(p.sizes, 1+64)
		p.bytes += 1 + 64
		p.signal()
	})
	if !errors.Is(err, context.Canceled) || len(p.queue) != 1 {
		t.Fatal("Next consumed a message published after cancellation", err, p.queue)
	}
}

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
			l, err := Listen(h, ListenerOptions{Listener: recorder, ConnectionMode: messenger.SecureMode, Addresses: []ceph.Address{{Type: 2, Endpoint: endpoint}}}, r)
			if err == nil || l != nil || !recorder.closed {
				t.Fatal(l, err, recorder.closed)
			}
		})
	}
}
