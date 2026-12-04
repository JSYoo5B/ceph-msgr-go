package session

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

func TestInstanceKeepsItsNonceAndIncreasesItsGlobalSequence(t *testing.T) {
	a, err := NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	if a.Nonce() == 0 {
		t.Fatal("instance nonce is zero")
	}
	nonce, previous := a.Nonce(), mustNextGlobalSeq(t, a, 0)
	for range 3 {
		next := mustNextGlobalSeq(t, a, 0)
		if next <= previous || a.Nonce() != nonce {
			t.Fatal("instance identity changed", nonce, a.Nonce(), previous, next)
		}
		previous = next
	}
	if (*Instance)(nil).Nonce() != 0 {
		t.Fatal("nil instance reported a nonce")
	}
}

// testInstance is an instance with a known nonce and global sequence.
func testInstance(nonce uint32, globalSeq uint64) *Instance {
	i := &Instance{nonce: nonce}
	i.globalSeq.Store(globalSeq)
	return i
}

func mustNextGlobalSeq(t *testing.T, i *Instance, floor uint64) uint64 {
	t.Helper()
	next, err := i.nextGlobalSeq(floor)
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// TestInstanceGlobalSequenceFollowsAFloor checks the pinned
// AsyncMessenger::get_global_seq(old) rule: a higher floor (a peer's
// RETRY_GLOBAL value) raises the instance's sequence before the increment, a
// lower one does not lower it, and the maximum is refused, not wrapped.
func TestInstanceGlobalSequenceFollowsAFloor(t *testing.T) {
	i := testInstance(7, 10)
	if got := mustNextGlobalSeq(t, i, 0); got != 11 {
		t.Fatal("next without floor", got)
	}
	if got := mustNextGlobalSeq(t, i, 500); got != 501 {
		t.Fatal("next above a higher floor", got)
	}
	if got := mustNextGlobalSeq(t, i, 3); got != 502 {
		t.Fatal("a lower floor lowered the sequence", got)
	}
	if _, err := testInstance(7, ^uint64(0)).nextGlobalSeq(0); !errors.Is(err, errGlobalSeqExhausted) {
		t.Fatal("exhausted sequence wrapped", err)
	}
	if _, err := testInstance(7, 1).nextGlobalSeq(^uint64(0)); !errors.Is(err, errGlobalSeqExhausted) {
		t.Fatal("exhausting floor wrapped", err)
	}
}

func TestHandshakeInstanceRequiresAnInstance(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	if tr, err := HandshakeInstance(context.Background(), client, msgr.Address{Type: 2}, 4, 0, nil, SecureMode, 4096, time.Second, nil); err == nil || tr != nil {
		t.Fatal("nil instance admitted", err)
	}
	if _, err := client.Write([]byte{0}); err == nil {
		t.Fatal("refused handshake left the connection open")
	}
}
