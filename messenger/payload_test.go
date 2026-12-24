package messenger

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestPayloadWriterOutlivesCall(t *testing.T) {
	local, remote := net.Pipe()
	s := New(&Transport{Conn: local, reader: transport.NewReader(local, 0), writer: transport.NewWriter(local, 0)}, Config{Replies: testReplies})
	t.Cleanup(func() { s.Fail(ErrClosed); _ = remote.Close(); s.Wait() })
	s.Start()
	released := make(chan struct{})
	l := payload.New(func() { close(released) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.Call(l.Context(ctx), message.Message{Type: ceph.MonCommandMessage, Data: make([]byte, 4096)})
		l.Release()
		done <- err
	}()
	_ = remote.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(remote, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	cancel()
	var unknown *OutcomeUnknownError
	if err := <-done; !errors.As(err, &unknown) {
		t.Fatal(err)
	}
	select {
	case <-released:
		t.Fatal("released during partial write")
	default:
	}
	s.Fail(ErrClosed)
	s.Wait()
	select {
	case <-released:
	default:
		t.Fatal("writer leaked charge")
	}
}

func TestPayloadControlResumption(t *testing.T) {
	next := make(chan resumablePeer, 1)
	s, first := newResumableSession(t, func(_ context.Context, state ResumeState) (*Transport, error) {
		local, remote := net.Pipe()
		next <- resumablePeer{r: transport.NewReader(remote, 0), c: remote}
		return &Transport{Conn: local, reader: transport.NewReader(local, 0), writer: transport.NewWriter(local, 0), Resume: state}, nil
	}, 0)
	released := make(chan struct{})
	l := payload.New(func() { close(released) })
	if err := s.SendControl(l.Context(t.Context()), message.Message{Type: 22, Data: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	l.Release()
	s.Start()
	m := readRequest(t, first.r)
	_ = first.c.Close()
	var peer resumablePeer
	select {
	case peer = <-next:
	case <-time.After(5 * time.Second):
		t.Fatal("no resumption")
	}
	defer func() { s.Fail(ErrClosed); _ = peer.c.Close() }()
	if r := readRequest(t, peer.r); r.Sequence != m.Sequence || r.Data[0] != 1 {
		t.Fatal(r)
	}
	select {
	case <-released:
		t.Fatal("released before ACK")
	default:
	}
	s.acknowledged(m.Sequence)
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("charge survived ACK")
	}
}
