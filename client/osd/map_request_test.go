package osd

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestRequestMapsLocalRefusals(t *testing.T) {
	c, ctx, peers := monOSDMapsTestFixture(t)
	for _, r := range []MapRequest{{FullFirst: 1}, {FullLast: 1}, {FullFirst: 2, FullLast: 1}, {IncrementalFirst: 1}, {IncrementalLast: 1}, {IncrementalFirst: 2, IncrementalLast: 1}} {
		if _, err := RequestMaps(ctx, c, r); !errors.Is(err, cephosd.ErrRequest) {
			t.Fatal(r, err)
		}
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := RequestMaps(canceled, c, MapRequest{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := RequestMaps(ctx, c, MapRequest{}); !errors.Is(err, messenger.ErrClosed) || len(peers) > 1 {
		t.Fatal(err, len(peers))
	}
}

func TestRequestMapsCanceledDuringAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, ctx, peers := monOSDMapsTestFixture(t)
		monOSDMapsTestNextPeer(t, ctx, peers)
		core := client.Of(c)
		if err := core.AcquireCall(ctx, nil); err != nil {
			t.Fatal(err)
		}
		defer core.ReleaseCall()
		call, stop := context.WithCancel(ctx)
		defer stop()
		done := clienttest.Go(func() (MapBatch, error) {
			return RequestMaps(call, c, MapRequest{FullFirst: 1, FullLast: 1})
		})
		synctest.Wait()
		select {
		case got := <-done:
			t.Fatal("bypassed occupied slot", got.Err)
		default:
		}
		stop()
		select {
		case got := <-done:
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(got.Err, context.Canceled) || errors.As(got.Err, &unknown) {
				t.Fatal("unsent map request", got.Err)
			}
		case <-ctx.Done():
			t.Fatal("map admission did not stop", ctx.Err())
		}
		if len(core.Calls) != 1 || len(peers) != 0 {
			t.Fatal("canceled admission took the slot or dialed a private MON")
		}
	})
}
