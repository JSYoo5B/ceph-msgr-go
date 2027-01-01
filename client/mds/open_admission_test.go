package mds

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestOpeningAdmissionLeavesSessionUnlocked(t *testing.T) {
	s := &Session{state: SessionOpening}
	if err := s.admitOpening(func() error {
		if !s.mu.TryLock() {
			t.Fatal("opening holds the dispatch lock")
		}
		defer s.mu.Unlock()
		if !s.admitting {
			t.Error("loss would forget pending admission")
		}
		return nil
	}); err != nil || !s.queued || s.admitting {
		t.Fatalf("admission state after send: %v", err)
	}
}

func TestOpeningLossRetainsAddress(t *testing.T) {
	c := &clientRef{core: &client.Core{Ctx: t.Context()}}
	m := &Connection{client: c}
	s := &Session{state: SessionOpening, conn: m, changed: make(chan struct{}), done: make(chan struct{})}
	m.cephfs = s
	if err := s.AcknowledgeFlush(t.Context(), 1); !errors.Is(err, ErrSessionNotOpen) {
		t.Fatalf("opening flush: %v", err)
	}
	err := s.admitOpening(func() error {
		if s.Status().State != SessionOpening {
			t.Fatal("unexpected state")
		}
		m.mdsTransportEnded(messenger.ErrClosed)
		return messenger.ErrClosed
	})
	if !errors.Is(err, messenger.ErrClosed) || s.Status().State != SessionLost || !c.mdsConns().unresolved[m.address] || m.cephfs != nil {
		t.Fatalf("lost admission: %v", err)
	}
}
