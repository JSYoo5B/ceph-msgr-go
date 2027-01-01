package messenger

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func pipeSession(t *testing.T) (*Session, net.Conn) {
	t.Helper()
	return pipeSessionWith(t, Config{WriteTimeout: 2 * time.Second})
}

func pipeSessionWith(t *testing.T, config Config) (*Session, net.Conn) {
	t.Helper()
	client, peer := net.Pipe()
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	s := New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0)}, config)
	t.Cleanup(func() { s.Fail(ErrClosed); _ = peer.Close(); s.Wait() })
	s.Start()
	return s, peer
}

// TestDeliverReportsWrittenNotSentAndUnknown holds the writer inside a
// first frame (nothing reads the pipe), so a second Deliver stays queued:
// its canceled wait withdraws it (ErrNotSent) and it is never written. The
// first Deliver returns nil only once its frame was read in full. A third
// Deliver whose write starts and then fails is uncertain.
func TestDeliverReportsWrittenNotSentAndUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, peer := pipeSession(t)
		first := make(chan error, 1)
		go func() {
			first <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("first")})
		}()
		prefix := make([]byte, 16)
		if _, err := io.ReadFull(peer, prefix); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-first:
			t.Fatal("Deliver returned before its frame was written", err)
		default:
		}
		ctx, cancel := context.WithCancel(context.Background())
		second := make(chan error, 1)
		go func() {
			second <- s.Deliver(ctx, message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("withdrawn")})
		}()
		synctest.Wait()
		if len(s.queue) == 0 {
			t.Fatal("missing queued delivery", len(s.queue))
		}
		cancel()
		if err := peertest.Receive(t, second); !errors.Is(err, ErrNotSent) || !errors.Is(err, context.Canceled) {
			t.Fatal("a queued, canceled Deliver must be known not sent", err)
		}
		third := make(chan error, 1)
		go func() {
			third <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("third")})
		}()
		reader := transport.NewReader(io.MultiReader(bytes.NewReader(prefix), peer), 0)
		if m := readRequest(t, reader); string(m.Front) != "first" {
			t.Fatal("first frame", m)
		}
		if err := peertest.Receive(t, first); err != nil {
			t.Fatal("a written Deliver must report nil", err)
		}
		if m := readRequest(t, reader); string(m.Front) != "third" || m.Sequence != 2 {
			t.Fatal("the withdrawn message was written, or consumed a sequence", m)
		}
		if err := peertest.Receive(t, third); err != nil {
			t.Fatal(err)
		}
		// A fourth write starts, then the transport fails mid-frame.
		fourth := make(chan error, 1)
		go func() {
			fourth <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: bytes.Repeat([]byte{1}, 4096)})
		}()
		if _, err := io.ReadFull(peer, make([]byte, 16)); err != nil {
			t.Fatal(err)
		}
		_ = peer.Close()
		var unknown *OutcomeUnknownError
		if err := peertest.Receive(t, fourth); !errors.As(err, &unknown) || errors.Is(err, ErrNotSent) {
			t.Fatal("a started, failed write must be uncertain", err)
		}
		if err := s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage}); !errors.Is(err, ErrNotSent) {
			t.Fatal("Deliver after the session failed must be known not sent", err)
		}
	})
}

// TestDeliverSessionFailureWithdrawsQueuedMessage fails the session while a
// Deliver is queued behind a held frame: it is known not sent.
func TestDeliverSessionFailureWithdrawsQueuedMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, peer := pipeSession(t)
		go func() {
			_ = s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("held")})
		}()
		if _, err := io.ReadFull(peer, make([]byte, 16)); err != nil {
			t.Fatal(err)
		}
		queued := make(chan error, 1)
		go func() {
			queued <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("queued")})
		}()
		synctest.Wait()
		if len(s.queue) == 0 {
			t.Fatal("missing queued delivery", len(s.queue))
		}
		cause := errors.New("test failure")
		s.Fail(cause)
		if err := peertest.Receive(t, queued); !errors.Is(err, ErrNotSent) || !errors.Is(err, cause) {
			t.Fatal("queued Deliver at session failure", err)
		}
	})
}

// TestDeliverCanceledBeforeWriterAdmissionIsNeverWritten queues a Deliver
// request behind a held frame and cancels its ctx with no waiter to
// withdraw it (the waiter's withdrawal has not run): the writer itself
// sees the end, reports it not sent and never writes it, and the next
// message takes the next sequence.
func TestDeliverCanceledBeforeWriterAdmissionIsNeverWritten(t *testing.T) {
	s, peer := pipeSession(t)
	first := make(chan error, 1)
	go func() {
		first <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("held")})
	}()
	prefix := make([]byte, 16)
	if _, err := io.ReadFull(peer, prefix); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r, err := s.queueDelivery(ctx, message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("canceled")})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	reader := transport.NewReader(io.MultiReader(bytes.NewReader(prefix), peer), 0)
	if m := readRequest(t, reader); string(m.Front) != "held" {
		t.Fatal("held frame", m)
	}
	if err := peertest.Receive(t, first); err != nil {
		t.Fatal(err)
	}
	if err := peertest.Receive(t, r.delivered); !errors.Is(err, ErrNotSent) || !errors.Is(err, context.Canceled) {
		t.Fatal("a request canceled before admission must be known not sent", err)
	}
	third := make(chan error, 1)
	go func() {
		third <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("next")})
	}()
	if m := readRequest(t, reader); string(m.Front) != "next" || m.Sequence != 2 {
		t.Fatal("the canceled request was written, or consumed a sequence", m)
	}
	if err := peertest.Receive(t, third); err != nil {
		t.Fatal(err)
	}
}

// TestDeliverCanceledDuringBeforeWriteIsNeverStarted ends the ctx inside
// the writer's admission callback, after the writer's first context check:
// its last check before the start sees the end, so the request is not sent
// and the next message takes the first sequence.
func TestDeliverCanceledDuringBeforeWriteIsNeverStarted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s, peer := pipeSessionWith(t, Config{WriteTimeout: 2 * time.Second, BeforeWrite: func(m message.Message) error {
		if string(m.Front) == "canceled" {
			cancel()
		}
		return nil
	}})
	r, err := s.queueDelivery(ctx, message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("canceled")})
	if err != nil {
		t.Fatal(err)
	}
	if err := peertest.Receive(t, r.delivered); !errors.Is(err, ErrNotSent) || !errors.Is(err, context.Canceled) {
		t.Fatal("a request canceled during admission must be known not sent", err)
	}
	next := make(chan error, 1)
	go func() {
		next <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("next")})
	}()
	if m := readRequest(t, transport.NewReader(peer, 0)); string(m.Front) != "next" || m.Sequence != 1 {
		t.Fatal("the canceled request was written, or consumed a sequence", m)
	}
	if err := peertest.Receive(t, next); err != nil {
		t.Fatal(err)
	}
}

// TestDeliverCanceledWhileWriterWaitsForLockIsNeverStarted holds the
// session lock once the writer has passed every check outside it and is
// about to take the lock for the start decision, cancels the ctx, and only
// then releases the lock. No waiter can withdraw the request (it is queued
// directly), so only the writer's decision under the lock stands between
// the ended ctx and the wire: the request is known not sent and the next
// message takes the first sequence.
func TestDeliverCanceledWhileWriterWaitsForLockIsNeverStarted(t *testing.T) {
	s, peer := pipeSession(t)
	reached, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	s.beforeStartLock = func() {
		close(reached)
		<-held
		s.beforeStartLock = nil // the writer alone reads it, after this
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, err := s.queueDelivery(ctx, message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("canceled")})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("writer did not reach the start decision")
	}
	s.mu.Lock()
	release()
	cancel()
	s.mu.Unlock()
	if err := peertest.Receive(t, r.delivered); !errors.Is(err, ErrNotSent) || !errors.Is(err, context.Canceled) {
		t.Fatal("a request canceled while the writer waited for the lock must be known not sent", err)
	}
	next := make(chan error, 1)
	go func() {
		next <- s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: []byte("next")})
	}()
	if m := readRequest(t, transport.NewReader(peer, 0)); string(m.Front) != "next" || m.Sequence != 1 {
		t.Fatal("the canceled request was written, or consumed a sequence", m)
	}
	if err := peertest.Receive(t, next); err != nil {
		t.Fatal(err)
	}
}
