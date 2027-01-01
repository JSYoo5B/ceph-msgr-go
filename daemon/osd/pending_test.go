package osd

import (
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
)

func TestAcceptReleasesPendingSlotsInOrder(t *testing.T) {
	first, second := new(HeartbeatSession), new(HeartbeatSession)
	slots := []*HeartbeatSession{first, second}
	var mu sync.Mutex
	changed := make(chan struct{})
	pending := slots
	for i, want := range []*HeartbeatSession{first, second} {
		got, err := daemoncore.PopPending(t.Context(), &mu, &pending, &changed, func() {}, func() error { return nil })
		if err != nil || got != want || slots[i] != nil {
			t.Fatalf("accept %d: got %p, want %p, retained %p, error %v", i, got, want, slots[i], err)
		}
	}
}
