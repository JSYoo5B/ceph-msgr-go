package osd

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestFailedSetupHoldsOSDSlotDuringCleanup(t *testing.T) {
	c := &client.Core{Ctx: t.Context()}
	var slots client.Registry[int32, *Connection]
	local, peer := net.Pipe()
	defer func() {
		if err := peer.Close(); err != nil {
			t.Error(err)
		}
	}()
	observed := false
	open := func(id int32, setup func(context.Context, *Connection) error) error {
		_, err := client.OpenTarget(t.Context(), c, &slots, id, client.TargetOptions[Connection]{Address: ceph.Address{}, Max: 1, Changed: ErrTargetChanged, Limit: ErrConnectionLimit,
			Create: func(ctx context.Context, cancel context.CancelFunc, g uint64) *Connection {
				return &Connection{ctx: ctx, cancel: cancel, generation: g, setupDone: make(chan struct{})}
			}, State: (*Connection).targetState, Setup: setup})
		return err
	}
	failure := errors.New("setup failed")
	err := open(1, func(_ context.Context, h *Connection) error {
		h.session = messenger.New(&messenger.Transport{Conn: local}, messenger.Config{OnClose: func(error) {
			observed = true
			select {
			case <-h.setupDone:
				t.Error("published before cleanup")
			default:
			}
			if err := open(2, func(context.Context, *Connection) error { return failure }); err != ErrConnectionLimit {
				t.Errorf("second setup during cleanup: %v", err)
			}
		}})
		return failure
	})
	if err != failure || !observed || slots.Len() != 0 {
		t.Fatalf("setup %v, observed %t, remaining %d", err, observed, slots.Len())
	}
}
