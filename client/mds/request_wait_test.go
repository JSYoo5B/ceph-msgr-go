package mds

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestRequestWaitersAcrossUnsafeReplyAndLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, stop := payloadSession(wire.DefaultLimit)
		defer stop()
		s.conn.cephfs = s
		s.changed = make(chan struct{})
		s.done = make(chan struct{})
		call, err := s.Submit(t.Context(), Request{Op: cephmds.OpGetattr})
		if err != nil {
			t.Fatal(err)
		}
		first := func() (Reply, error) { return call.Wait(t.Context()) }
		a, b := clienttest.Go(first), clienttest.Go(first)
		safe := clienttest.Go(func() (Reply, error) { return call.WaitSafe(t.Context()) })
		ctx, cancel := context.WithCancel(t.Context())
		local := clienttest.Go(func() (Reply, error) { return call.Wait(ctx) })
		synctest.Wait()
		cancel()
		if got := clienttest.Receive(t, local); !errors.Is(got.Err, context.Canceled) {
			t.Fatal(got)
		}
		if err := s.conn.dispatchCephFS(cephfsReply(call.op, call.Transaction(), 0, false, []byte{7})); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for _, done := range []<-chan clienttest.Result[Reply]{a, b} {
			got := clienttest.Receive(t, done)
			if got.Err != nil || got.Value.Safe || len(got.Value.Trace) != 1 || got.Value.Trace[0] != 7 {
				t.Fatal(got)
			}
			got.Value.Trace[0] = 0
		}
		select {
		case got := <-safe:
			t.Fatal("unsafe reply completed WaitSafe", got)
		default:
		}
		s.finish(SessionLost, messenger.ErrClosed)
		got := clienttest.Receive(t, safe)
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(got.Err, &unknown) || !errors.Is(got.Err, messenger.ErrClosed) {
			t.Fatal(got)
		}
		if r, err := first(); err != nil || r.Safe || len(r.Trace) != 1 || r.Trace[0] != 7 {
			t.Fatal(r, err)
		}
	})
}
