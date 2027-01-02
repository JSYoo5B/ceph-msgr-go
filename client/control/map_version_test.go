package control

import (
	"context"
	"errors"
	"testing"
	"time"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestMapVersionRoundTripAndRefusals(t *testing.T) {
	fsid := [16]byte{1, 2, 3}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, mockOptions(t, 20, fsid))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	for _, kind := range []MapKind{OSDMapKind, MonMapKind} {
		got, err := c.MapVersion(ctx, kind)
		if err != nil || got != (cephmon.MapVersion{Newest: 42, Oldest: 3}) {
			t.Fatal(kind, got, err)
		}
	}
	if _, err := c.MapVersion(ctx, "pgmap"); err == nil {
		t.Fatal("unsupported map kind sent")
	}
	waitCtx, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	defer stop()
	var unknown *messenger.OutcomeUnknownError
	if _, err := c.MapVersion(waitCtx, FSMapKind); !errors.As(err, &unknown) {
		t.Fatal("an unanswered request is not an unknown outcome", err)
	}
	if _, err := c.MapVersion(ctx, MDSMapKind); !errors.As(err, &unknown) {
		t.Fatal("a reply with another handle was accepted", err)
	}
}
