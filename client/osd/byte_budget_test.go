package osd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestPayloadAcrossTargets(t *testing.T) {
	const size = 4096
	c, peers, _ := reconnectBudgetClient(t, control.OSDProfileObjectHash, size)
	a, p := reconnectOpen(t, c, peers, 0)
	b, q := reconnectOpen(t, c, peers, 1)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	write := func(n int) Request {
		r := osdTestRequest()
		r.Operations = []Operation{{Code: WriteFull, Length: uint64(n), Data: make([]byte, n)}}
		return r
	}
	if _, err := a.Request(ctx, write(size+1)); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	cmd := ceph.Command{JSON: []byte(`{"prefix":"version"}`), Input: make([]byte, size)}
	if _, err := c.MonCommand(ctx, cmd); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	if _, err := b.Command(ctx, cmd); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	start := func(ctx context.Context, o *Connection, n int) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := o.Request(ctx, write(n)); done <- err }()
		return done
	}
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	done := start(first, a, size)
	p.next(t)
	wait := func(ctx context.Context) <-chan error {
		op := &osdMapsWaitContext{Context: ctx, waiting: make(chan struct{})}
		res := start(op, b, 1)
		select {
		case <-op.waiting:
		case err := <-res:
			t.Fatal("unexpected admission result", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if len(b.client.core.Calls) != 1 {
			t.Fatal("byte waiter occupied a slot")
		}
		return res
	}
	second, end := context.WithCancel(ctx)
	waiting := wait(second)
	end()
	if err := <-waiting; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	waiting = wait(ctx)
	cancel()
	var unknown *messenger.OutcomeUnknownError
	if err := <-done; !errors.As(err, &unknown) {
		t.Fatal(err)
	}
	if got := q.next(t); len(got.Data) != 1 {
		t.Fatal("wrong payload")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; !errors.As(err, &unknown) {
		t.Fatal(err)
	}
	again := start(ctx, a, size)
	p.next(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-again; !errors.As(err, &unknown) {
		t.Fatal(err)
	}
}
