package osd

import (
	"context"
	"errors"
	"testing"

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
