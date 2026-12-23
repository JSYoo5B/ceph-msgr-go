package mds

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestSessionCancelBeforePublish(t *testing.T) {
	s := &Session{changed: make(chan struct{})}
	got := clienttest.CancelBeforePublish(t, &s.mu, s.Next, func() { s.events = []SessionEvent{{Arrival: 9}} })
	if got.Arrival != 9 {
		t.Fatal(got)
	}
}
