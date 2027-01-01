package messenger

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestNilLinkCloseCause(t *testing.T) {
	r := &Lossless{links: make(map[ceph.Address]*Link)}
	addresses := []ceph.Address{{Type: 2}}
	for _, mark := range []bool{true, false} {
		l := r.newLinkLocked(addresses)
		if mark {
			r.MarkDown(addresses, nil)
		} else {
			l.CloseWith(nil)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err := l.Next(ctx)
		cancel()
		if !errors.Is(err, ErrClosed) || !errors.Is(l.Err(), ErrClosed) {
			t.Fatalf("close: %v, next: %v", l.Err(), err)
		}
	}
}

func TestLosslessSequenceBoundaries(t *testing.T) {
	r := &Lossless{instance: &Instance{}, links: make(map[ceph.Address]*Link)}
	r.instance.globalSeq.Store(^uint64(0))
	if r.NextGlobalSeq() != 0 || r.instance.globalSeq.Load() != ^uint64(0) {
		t.Fatal("global sequence wrapped")
	}
	r.config.Policy = PeerNoReset
	r.config.MaxInboundMessages = 2
	l := r.newLinkLocked([]ceph.Address{{Type: 2}})
	// The peer retained seq 2 after seq 1 was acknowledged before restart.
	for range 2 {
		if !l.received(l.attempt, message.Message{Sequence: 2}) {
			t.Fatal("fault on carried message")
		}
	}
	if l.Err() != nil || l.inSeq != 2 || len(l.inbound) != 1 || !l.ackDue {
		t.Fatal("carried message was lost or duplicated", l.Err())
	}
}
