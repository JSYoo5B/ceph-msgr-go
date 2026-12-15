package messenger

import (
	"bytes"
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"
	"net"
	"testing"
	"time"
)

func TestCancellationDuringPartialWriteFinishesFrameAndPreservesOtherCall(t *testing.T) {
	client, peer := net.Pipe()
	_ = peer.SetDeadline(time.Now().Add(3 * time.Second))
	s := New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0)}, Config{Replies: testReplies, WriteTimeout: 2 * time.Second}, nil, nil)
	t.Cleanup(func() { s.Fail(ErrClosed); _ = peer.Close(); s.Wait() })
	s.Start()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := s.Call(ctx, message.Message{Type: ceph.MonCommandMessage, Front: []byte("cancelled")})
		a <- err
	}()
	prefix := make([]byte, 16)
	if _, err := io.ReadFull(peer, prefix); err != nil {
		t.Fatal(err)
	}
	// net.Pipe blocks the remaining bytes. Cancellation must release the
	// caller but cannot abandon the frame or change the shared deadline.
	cancel()
	var unknown *OutcomeUnknownError
	if err := <-a; !errors.Is(err, context.Canceled) || !errors.As(err, &unknown) {
		t.Fatal("partial write lost uncertain outcome", err)
	}
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage, Front: []byte("live")})
		b <- err
	}()
	r := transport.NewReader(io.MultiReader(bytes.NewReader(prefix), peer), 0)
	w := transport.NewWriter(peer, 0)
	first, second := readRequest(t, r), readRequest(t, r)
	if string(first.Front) != "cancelled" || string(second.Front) != "live" || second.Sequence != first.Sequence+1 {
		t.Fatal("partial frame interrupted stream", first, second)
	}
	reply(t, w, first, 1) // The canceled call's late response is ignored.
	reply(t, w, second, 2)
	if err := <-b; err != nil {
		t.Fatal("another call was affected by cancellation", err)
	}
}

func TestTruncatedResponseCannotEstablishCommandOutcome(t *testing.T) {
	client, peer := net.Pipe()
	_ = peer.SetDeadline(time.Now().Add(3 * time.Second))
	s := New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0)}, Config{Replies: testReplies, WriteTimeout: time.Second}, nil, nil)
	t.Cleanup(func() { s.Fail(ErrClosed); _ = peer.Close(); s.Wait() })
	s.Start()
	done := make(chan error, 1)
	go func() {
		_, err := s.Call(context.Background(), message.Message{Type: ceph.MonCommandMessage})
		done <- err
	}()
	m := readRequest(t, transport.NewReader(peer, 0))
	m.Type, m.Sequence, m.Front = ceph.MonCommandReplyMessage, 1, []byte("response")
	var encoded bytes.Buffer
	if err := transport.NewWriter(&encoded, 0).Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
	if err := transport.WriteFull(peer, encoded.Bytes()[:encoded.Len()-1]); err != nil {
		t.Fatal(err)
	}
	_ = peer.Close()
	var unknown *OutcomeUnknownError
	if err := <-done; !errors.As(err, &unknown) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("partial response classified as completion", err)
	}
	s.Wait()
}
