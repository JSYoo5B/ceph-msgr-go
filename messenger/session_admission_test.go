package messenger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestCallRequiresReplyBeforeID(t *testing.T) {
	for name, table := range map[string]map[uint16]uint16{"empty": nil, "partial": {22: 23}} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			incoming := make(chan message.Message, 1)
			ids := 0
			s, peer := pipeSessionWith(t, Config{Replies: table, NextTransaction: func() (uint64, error) { ids++; return 7, nil }, OnMessage: func(m message.Message) error { incoming <- m; return nil }})
			m := message.Message{Type: ceph.MonCommandMessage}
			_, err := s.Call(ctx, m)
			_, fixedErr := s.CallAt(ctx, m, 8)
			if err == nil || fixedErr == nil || ctx.Err() != nil || ids != 0 || s.sent.Load() != 0 {
				t.Fatalf("unmapped calls: %v, %v, IDs %d", err, fixedErr, ids)
			}
			if err := s.Send(ctx, m); err != nil {
				t.Fatal(err)
			}
			got := readRequest(t, transport.NewReader(peer, 0))
			if got.Type != m.Type || got.Sequence != 1 || got.Transaction != 0 {
				t.Fatal(got)
			}
			reply(t, transport.NewWriter(peer, 0), got, 1)
			select {
			case unsolicited := <-incoming:
				if unsolicited.Type != ceph.MonCommandReplyMessage {
					t.Fatal(unsolicited)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestPendingTransactionCollision(t *testing.T) {
	for _, source := range []string{"callback", "counter", "fixed"} {
		t.Run(source, func(t *testing.T) {
			s, r, w := testSession(t)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if source == "callback" {
				s.config.NextTransaction = func() (uint64, error) { return 7, nil }
			}
			s.Start()
			first := message.Message{Type: ceph.MonCommandMessage, Front: []byte("first")}
			result := make(chan response, 1)
			go func() {
				var m message.Message
				var err error
				if source == "counter" {
					m, err = s.CallAt(ctx, first, 1)
				} else {
					m, err = s.Call(ctx, first)
				}
				result <- response{message: m, err: err}
			}()
			pending := readRequest(t, r)
			second := message.Message{Type: first.Type, Front: []byte("second")}
			var err error
			if source == "fixed" {
				_, err = s.CallAt(ctx, second, pending.Transaction)
			} else {
				_, err = s.Call(ctx, second)
			}
			if !errors.Is(err, ErrTransactionInUse) || s.sent.Load() != 1 {
				t.Fatalf("collision %v, sent %d", err, s.sent.Load())
			}
			reply(t, w, pending, 1)
			got := <-result
			if got.err != nil || got.message.Transaction != pending.Transaction || string(got.message.Front) != "first" {
				t.Fatal(got)
			}
		})
	}
}

func TestOneWayAdmission(t *testing.T) {
	s, _, _ := testSession(t)
	s.Start()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, send := range []func(context.Context, message.Message) error{s.Send, s.SendControl} {
		for range 64 {
			if err := send(ctx, message.Message{}); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
	}
	cause := errors.New("terminal")
	s.Fail(cause)
	s.Wait()
	for _, send := range []func(context.Context, message.Message) error{s.Send, s.SendControl, s.Deliver} {
		for range 64 {
			if err := send(t.Context(), message.Message{}); !errors.Is(err, cause) {
				t.Fatal(err)
			}
		}
	}
	if len(s.queue) != 0 {
		t.Fatal("queued after termination")
	}
}

func TestOneWayFailureDuringAdmission(t *testing.T) {
	for _, control := range []bool{false, true} {
		s, _, _ := testSession(t)
		send := s.Send
		if control {
			send = s.SendControl
		}
		// Hold the writer back so queue admission must wait for failure.
		for range cap(s.queue) {
			s.queue <- &request{}
		}
		entered := make(chan struct{})
		ctx := admissionContext{Context: t.Context(), check: func() error { close(entered); return nil }}
		result := make(chan error, 1)
		go func() { result <- send(ctx, message.Message{}) }()
		<-entered
		s.Fail(ErrClosed)
		if err := <-result; !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	}
}
