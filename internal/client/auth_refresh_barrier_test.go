package client

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// TestAuthRefreshBarrierMatchesErrTicket pins the public kind of the barrier
// error, which a caller sees joined with the other failures when the context
// ends right after a barrier retry.
func TestAuthRefreshBarrierMatchesErrTicket(t *testing.T) {
	if !errors.Is(errAuthRefreshBarrier, ceph.ErrTicket) {
		t.Fatal("errAuthRefreshBarrier does not match ceph.ErrTicket")
	}
	if !errors.Is(errors.Join(errors.New("other"), errAuthRefreshBarrier), ceph.ErrTicket) {
		t.Fatal("a joined barrier error does not match ceph.ErrTicket")
	}
	if got, want := errAuthRefreshBarrier.Error(), "ceph: MON tickets may predate the auth epoch key refresh"; got != want {
		t.Fatalf("message %q, want %q", got, want)
	}
}
