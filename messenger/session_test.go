package messenger

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func testSession(t *testing.T) (*Session, *transport.Reader, *transport.Writer) {
	t.Helper()
	client, peer := net.Pipe()
	_ = peer.SetDeadline(time.Now().Add(3 * time.Second))
	s := New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0)}, Config{Replies: testReplies, WriteTimeout: time.Second})
	t.Cleanup(func() { s.Fail(ErrClosed); _ = peer.Close(); s.Wait() })
	return s, transport.NewReader(peer, 0), transport.NewWriter(peer, 0)
}
func readRequest(t *testing.T, r *transport.Reader) message.Message {
	t.Helper()
	for {
		f, err := r.Read()
		if err != nil {
			t.Fatal(err)
		}
		if f.Tag == transport.Message {
			m, err := transport.DecodeMessage(f)
			if err != nil {
				t.Fatal(err)
			}
			return m
		}
	}
}
func reply(t *testing.T, w *transport.Writer, m message.Message, seq uint64) {
	t.Helper()
	m.Type = ceph.MonCommandReplyMessage
	m.Sequence = seq
	m.AckSequence = 0
	if err := w.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
}

func TestCancelOneConcurrentRequestAndConsumeLateReply(t *testing.T) {
	s, r, w := testSession(t)
	s.Start()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage, Front: []byte("a")})
		a <- err
	}()
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage, Front: []byte("b")})
		b <- err
	}()
	first, second := readRequest(t, r), readRequest(t, r)
	if string(first.Front) == "b" {
		first, second = second, first
	}
	cancel()
	err := <-a
	var unknown *OutcomeUnknownError
	if !errors.Is(err, context.Canceled) || !errors.As(err, &unknown) {
		t.Fatal("sent cancellation lost unknown outcome", err)
	}
	reply(t, w, second, 1)
	if err := <-b; err != nil {
		t.Fatal("other request affected", err)
	}
	reply(t, w, first, 2) // Late reply must not be reassigned to another request.
	c := make(chan error, 1)
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage, Front: []byte("c")})
		c <- err
	}()
	third := readRequest(t, r)
	if string(third.Front) != "c" {
		t.Fatal("stream corrupted")
	}
	reply(t, w, third, 3)
	if err := <-c; err != nil {
		t.Fatal(err)
	}
}

func TestQueuedCancellationIsNeverTransmitted(t *testing.T) {
	s, r, w := testSession(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage, Front: []byte("cancelled")})
		done <- err
	}()
	queued := <-s.queue
	cancel()
	err := <-done
	var unknown *OutcomeUnknownError
	if !errors.Is(err, context.Canceled) || errors.As(err, &unknown) {
		t.Fatal("queued cancellation", err)
	}
	s.queue <- queued
	s.Start()
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage, Front: []byte("live")})
		done <- err
	}()
	live := readRequest(t, r)
	if string(live.Front) != "live" || live.Sequence != 1 {
		t.Fatal("cancelled request transmitted")
	}
	reply(t, w, live, 1)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTransportACKDoesNotCompleteCommand(t *testing.T) {
	s, r, w := testSession(t)
	s.Start()
	done := make(chan error, 1)
	go func() {
		got, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage})
		if err == nil && (got.Type != ceph.MonCommandReplyMessage || string(got.Front) != "response") {
			err = errors.New("command completed without the daemon reply")
		}
		done <- err
	}()
	m := readRequest(t, r)
	e := wire.Encoder{}
	e.U64(m.Sequence)
	if err := w.Write(transport.Frame{Tag: transport.Ack, Segments: [][]byte{e.Data}}); err != nil {
		t.Fatal(err)
	}
	// The read loop handles the ACK before it can echo this keepalive.
	if err := w.Write(transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{e.Data}}); err != nil {
		t.Fatal(err)
	}
	frame, err := r.Read()
	if err != nil || frame.Tag != transport.KeepaliveAck {
		t.Fatal("ACK processing barrier failed", frame.Tag, err)
	}
	s.mu.Lock()
	pending := s.pending[m.Transaction] != nil
	s.mu.Unlock()
	if !pending {
		t.Fatal("ACK removed the pending command")
	}
	m.Front = []byte("response")
	reply(t, w, m, 1)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCloseReleasesRequestsAndWorkers(t *testing.T) {
	s, r, _ := testSession(t)
	s.Start()
	done := make(chan error, 1)
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage})
		done <- err
	}()
	readRequest(t, r)
	s.Fail(ErrClosed)
	err := <-done
	var unknown *OutcomeUnknownError
	if !errors.Is(err, ErrClosed) || !errors.As(err, &unknown) {
		t.Fatal(err)
	}
	s.Wait()
	if _, err := s.Call(context.Background(), message.Message{}); !errors.Is(err, ErrClosed) {
		t.Fatal("closed session accepted request")
	}
}

func TestCancellationDuringDispatchRemainsConservative(t *testing.T) {
	s, _, _ := testSession(t)
	r := &request{started: true}
	s.pending[1] = r
	s.mu.Lock()
	s.remove(1)
	s.mu.Unlock() // Dispatch has removed it but hasn't delivered its result yet.
	var unknown *OutcomeUnknownError
	if err := s.abandon(1, r, context.Canceled); !errors.As(err, &unknown) {
		t.Fatal("race lost delivery state", err)
	}
}

func TestWrongReplyTypeFailsAllSentRequestsWithUnknownOutcomes(t *testing.T) {
	s, r, w := testSession(t)
	s.Start()
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage})
			done <- err
		}()
	}
	first := readRequest(t, r)
	readRequest(t, r)
	first.Type = ceph.MgrCommandReplyMessage // Wrong daemon reply, same TID.
	first.Sequence = 1
	if err := w.Write(transport.MessageFrame(first)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		var unknown *OutcomeUnknownError
		if err := <-done; !errors.Is(err, message.ErrFrame) || !errors.As(err, &unknown) {
			t.Fatal("invalid response lost a sent request's outcome", err)
		}
	}
	s.Wait()
}

func TestReplyForUnsentRequestCannotCompleteIt(t *testing.T) {
	s, _, w := testSession(t)
	done := make(chan error, 1)
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage})
		done <- err
	}()
	queued := <-s.queue // Writer remains paused; nothing has been transmitted.
	s.wg.Add(1)
	loops := &sync.WaitGroup{}
	loops.Add(1)
	go s.readLoop(s.transport, 0, make(chan struct{}), loops)
	m := message.Message{Sequence: 1, Transaction: queued.message.Transaction, Type: ceph.MonCommandReplyMessage}
	if err := w.Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
	var unknown *OutcomeUnknownError
	if err := <-done; !errors.Is(err, message.ErrFrame) || errors.As(err, &unknown) {
		t.Fatal("unsolicited reply completed an unsent command", err)
	}
	s.Wait()
}
