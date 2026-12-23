package mon

import "testing"

func TestAcceptReleasesPendingSlotsInOrder(t *testing.T) {
	first, second := new(Peer), new(Peer)
	slots := []*Peer{first, second}
	l := &Listener{changed: make(chan struct{}), pending: slots}
	for i, want := range []*Peer{first, second} {
		got, err := l.Accept(t.Context())
		if err != nil || got != want || slots[i] != nil {
			t.Fatalf("accept %d: got %p, want %p, retained %p, error %v", i, got, want, slots[i], err)
		}
	}
}
