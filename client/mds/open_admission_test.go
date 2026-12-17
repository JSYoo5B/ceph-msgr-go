package mds

import "testing"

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
