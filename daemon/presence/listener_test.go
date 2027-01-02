package presence

import (
	"context"
	"errors"
	"testing"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// rawOnlyType is a message type the peer delivers raw only (no MGR daemon
// message has it).
const rawOnlyType = 0x7f0

// TestMgrListenerCanceledWaitsConsumeNothing calls Accept with a peer
// queued and Next with a message queued, each with a canceled context.
func TestMgrListenerCanceledWaitsConsumeNothing(t *testing.T) {
	p := &Peer{options: ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}, inbound: daemon.NewCountedQueue[InboundMessage](1<<20, 4)}
	if err := p.enqueue(message.Message{Type: rawOnlyType, Front: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Next(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("Next", err)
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
	p := &Peer{options: ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}, inbound: daemon.NewCountedQueue[InboundMessage](1<<20, 4)}
	cause := errors.New("test transport loss")
	p.inbound.Close(cause)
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
	p := &Peer{options: ListenerOptions{MaxBufferedMessages: 4, MaxBufferedBytes: 1 << 20}, inbound: daemon.NewCountedQueue[InboundMessage](1<<20, 4)}
	err := clienttest.ContendedCancel(t, &p.inbound.Mu, func(ctx context.Context) error {
		_, err := p.Next(ctx)
		return err
	}, func() {
		if !p.inbound.PushLocked(InboundMessage{Type: rawOnlyType, Front: []byte{1}}, 65) {
			t.Error("publication refused")
		}
	})
	if !errors.Is(err, context.Canceled) || p.inbound.Len() != 1 {
		t.Fatal("Next consumed a message published after cancellation", err, p.inbound.Len())
	}
}

func TestPeerPreSendFailures(t *testing.T) {
	ctx := t.Context()
	command := &Peer{commandsOnly: true}
	small := &Peer{options: ListenerOptions{MaxFrameSize: 1}}
	for name, err := range map[string]error{
		"command peer":       command.Configure(ctx, cephmgr.MgrConfigureData{}),
		"configure encoding": small.Configure(ctx, cephmgr.MgrConfigureData{}),
		"missing close":      new(PeerClose).Acknowledge(ctx),
		"missing command":    new(PeerCommand).Reply(ctx, 0, "", nil),
		"missing echo":       (&PeerClose{handle: &peerReply{}}).Acknowledge(ctx),
	} {
		if !errors.Is(err, messenger.ErrNotSent) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
