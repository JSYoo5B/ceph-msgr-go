package daemoncore

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
)

func TestAcceptReleasesPendingSlotsInOrder(t *testing.T) {
	first, second := new(presence.Peer), new(presence.Peer)
	slots := []*presence.Peer{first, second}
	l := NewCommandListener(presence.ListenerOptions{}).l
	t.Cleanup(func() { _ = l.Close() })
	l.pending = slots
	for i, want := range []*presence.Peer{first, second} {
		got, err := l.Accept(t.Context())
		if err != nil || got != want || slots[i] != nil {
			t.Fatalf("accept %d: got %p, want %p, retained %p, error %v", i, got, want, slots[i], err)
		}
	}
}
