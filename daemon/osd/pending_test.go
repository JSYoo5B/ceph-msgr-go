package osd

import "testing"

func TestAcceptReleasesPendingSlotsInOrder(t *testing.T) {
	first, second := new(HeartbeatSession), new(HeartbeatSession)
	slots := []*HeartbeatSession{first, second}
	l := &osdAcceptor[*HeartbeatSession, HeartbeatIdentity]{changed: make(chan struct{}), pending: slots}
	for i, want := range []*HeartbeatSession{first, second} {
		got, err := l.accept(t.Context())
		if err != nil || got != want || slots[i] != nil {
			t.Fatalf("accept %d: got %p, want %p, retained %p, error %v", i, got, want, slots[i], err)
		}
	}
}
