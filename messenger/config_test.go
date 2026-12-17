package messenger

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"testing"
	"time"
)

func TestSessionConfigBounds(t *testing.T) {
	for _, c := range []Config{{}, {KeepaliveInterval: -1}, {KeepaliveTimeout: 15 * time.Second}, {WriteTimeout: -1}, {ResumeTimeout: -1}, {MaxUnacked: -1}} {
		a, b := net.Pipe()
		s := New(&Transport{Conn: a}, c)
		if c.WriteTimeout == 0 && c.KeepaliveInterval == 0 && c.KeepaliveTimeout == 0 && c.ResumeTimeout == 0 && c.MaxUnacked == 0 {
			if s.Err() != nil || s.config.WriteTimeout != 10*time.Second {
				t.Fatal("invalid defaults")
			}
			s.Fail(nil)
		} else if s.Err() == nil {
			t.Fatal("invalid config accepted", c)
		}
		s.Wait()
		_ = b.Close()
	}
}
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
	l := r.newLinkLocked([]ceph.Address{{Type: 2}})
	l.received(l.attempt, message.Message{Sequence: 2})
	if !errors.Is(l.Err(), message.ErrFrame) || l.inSeq != 0 {
		t.Fatal("accepted a gap", l.Err())
	}
}
