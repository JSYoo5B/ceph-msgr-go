package objectsession

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestCommandRefusalsDoNotConsumeSlotOrTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := scriptedSession(t, func(message.Message, func(message.Message) error) (bool, error) {
		return true, errors.New("unexpected command")
	})
	s.limit = 512
	cmd := ceph.Command{JSON: []byte(`{"prefix":"version"}`)}
	check := func(input ceph.Command, pg *osd.CommandPG, want error) {
		t.Helper()
		got, err := s.Command(ctx, input, pg)
		if !errors.Is(err, want) || !errors.Is(err, messenger.ErrNotSent) || got.Submission.Transaction != 0 || s.owner.InFlight() != 0 || s.owner.Transactions.Load() != 0 {
			t.Fatal(got, err, s.owner.InFlight(), s.owner.Transactions.Load())
		}
	}
	check(ceph.Command{JSON: cmd.JSON, Input: make([]byte, int(s.limit)-256-len(cmd.JSON)+1)}, nil, messenger.ErrLimitExceeded)
	check(ceph.Command{JSON: []byte(`{"prefix":"query","pgid":"1.0"}`)}, &osd.CommandPG{Pool: 1, Primary: 1}, osd.ErrCommandTarget)
	s.owner.Transactions.Store(math.MaxUint64)
	got, err := s.Command(ctx, cmd, nil)
	if !errors.Is(err, messenger.ErrNotSent) || !strings.Contains(err.Error(), "target transaction IDs exhausted") || got.Submission.Transaction != 0 || s.owner.Transactions.Load() != math.MaxUint64 || s.owner.InFlight() != 0 {
		t.Fatal(got, err, s.owner.Transactions.Load(), s.owner.InFlight())
	}
}

func TestSessionCancellationBeforeAndAfterWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sent := make(chan message.Message, 2)
	s := scriptedSession(t, func(m message.Message, _ func(message.Message) error) (bool, error) {
		sent <- m
		return true, nil
	})
	first, stop := context.WithCancel(ctx)
	defer stop()
	done := clienttest.Go(func() (osd.Reply, error) {
		return s.Request(first, osd.Request{Object: osd.Object{Pool: 1, Name: "object"}, MapEpoch: 5, Operations: []osd.Operation{{Code: osd.Read, Length: 1}}})
	})
	select {
	case m := <-sent:
		if m.Type != ceph.OSDOpMessage || m.Transaction != 1 || s.owner.InFlight() != 1 {
			t.Fatal(m, s.owner.InFlight())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waiting, abort := context.WithCancel(ctx)
	defer abort()
	ready := make(chan struct{}, 1)
	blocked := clienttest.Go(func() (osd.CommandResult, error) {
		return s.Command(clienttest.ObserveWait(waiting, ready), ceph.Command{JSON: []byte(`{"prefix":"version"}`)}, nil)
	})
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	abort()
	select {
	case r := <-blocked:
		if !errors.Is(r.Err, context.Canceled) || !errors.Is(r.Err, messenger.ErrNotSent) || r.Value.Submission.Transaction != 0 || s.owner.InFlight() != 1 || s.owner.Transactions.Load() != 1 {
			t.Fatal(r, s.owner.InFlight(), s.owner.Transactions.Load())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case r := <-done:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(r.Err, &unknown) || !errors.Is(r.Err, context.Canceled) || r.Value.Submission.Transaction != 1 || r.Value.Submission.MapEpoch != 5 || s.owner.InFlight() != 0 {
			t.Fatal(r, s.owner.InFlight())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestRequestAdjustmentAndReplyIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := scriptedSession(t, func(m message.Message, send func(message.Message) error) (bool, error) {
		if m.Type != ceph.OSDOpMessage || m.Version != 6 || !bytes.Contains(m.Front, []byte("object")) || bytes.Contains(m.Front, []byte("original")) {
			return true, errors.New("expected adjusted object on the wire")
		}
		reply := readReply([]byte("ok"))
		reply.Transaction = m.Transaction
		if m.Transaction == 2 {
			// Keep a valid frame and the right TID, but answer for another object.
			reply.Front = bytes.Replace(reply.Front, []byte("object"), []byte("other!"), 1)
		}
		return true, send(reply)
	})
	req := osd.Request{Object: osd.Object{Pool: 1, Name: "original"}, MapEpoch: 5, Operations: []osd.Operation{{Code: osd.Read, Length: 2}}}
	adjust := func(input *osdproto.Request) {
		if input.Object != "original" || s.owner.InFlight() != 1 {
			t.Fatal("adjustment must run under a slot", input.Object, s.owner.InFlight())
		}
		input.Object = "object"
	}
	got, err := s.RequestWith(ctx, req, adjust)
	if err != nil || got.Transaction != 1 || got.Submission.Transaction != 1 || got.Submission.MapEpoch != 5 || len(got.Operations) != 1 || string(got.Operations[0].Data) != "ok" || s.owner.InFlight() != 0 {
		t.Fatal("adjusted read", got, err, s.owner.InFlight())
	}
	got, err = s.RequestWith(ctx, req, adjust)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), "does not match request identity") || got.Submission.Transaction != 2 || got.Submission.MapEpoch != 5 || s.owner.InFlight() != 0 {
		t.Fatal("foreign reply", got, err, s.owner.InFlight())
	}
	select {
	case <-s.Done():
	case <-ctx.Done():
		t.Fatal("invalid reply did not terminate session", ctx.Err())
	}
	if !errors.Is(s.Err(), message.ErrFrame) {
		t.Fatal("terminal cause", s.Err())
	}
	got, err = s.Request(ctx, req)
	if !errors.Is(err, s.Err()) || errors.As(err, &unknown) || got.Submission.Transaction != 0 || s.owner.Transactions.Load() != 2 || s.owner.InFlight() != 0 {
		t.Fatal("request after failure", got, err, s.owner.Transactions.Load(), s.owner.InFlight())
	}
}
