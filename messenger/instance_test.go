package messenger

import (
	"errors"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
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
	if (*Instance)(nil).Address() != (ceph.Address{}) {
		t.Fatal("nil instance reported an address")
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

// TestInstanceSharedAddressIsSelectedOnce checks which HELLO report selects
// the one address: the first with an IP. It keeps the wire family and scope,
// and neither another family nor a blank report changes it afterwards.
func TestInstanceSharedAddressIsSelectedOnce(t *testing.T) {
	blank := []ceph.Address{
		{},
		{Type: 2, Nonce: 9},
		{Type: 2, Endpoint: netip.MustParseAddrPort("0.0.0.0:7")},
		{Type: 2, Endpoint: netip.MustParseAddrPort("[::]:7")},
		{Type: 2, Endpoint: netip.MustParseAddrPort("[::ffff:0.0.0.0]:7")},
	}
	v4 := ceph.Address{Type: 1, Nonce: 9, Endpoint: netip.MustParseAddrPort("192.0.2.7:4711")}
	v6 := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("[fe80::7]:4711"), FlowInfo: 5, ScopeID: 3}
	mapped := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("[::ffff:192.0.2.7]:4711")}
	for _, tc := range []struct {
		name        string
		first, want ceph.Address
	}{
		{"IPv4", v4, ceph.Address{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("192.0.2.7:0")}},
		{"IPv6", v6, ceph.Address{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("[fe80::7]:0"), FlowInfo: 5, ScopeID: 3}},
		{"mapped IPv4", mapped, ceph.Address{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("[::ffff:192.0.2.7]:0")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := testInstance(7, 1)
			if i.connectionAddress(tc.first); i.Address() != (ceph.Address{}) {
				t.Fatal("a connection with an address of its own selected one", i.Address())
			}
			for _, report := range blank {
				if got, err := i.sharedAddress(report); !errors.Is(err, errNoClientAddress) || got != (ceph.Address{}) || i.Address() != (ceph.Address{}) {
					t.Fatal("a report without an IP selected an address", report, got, err)
				}
			}
			for _, report := range append([]ceph.Address{tc.first, v4, v6, mapped}, blank...) {
				if got, err := i.sharedAddress(report); err != nil || got != tc.want || i.Address() != tc.want {
					t.Fatalf("after %+v: %+v %v, want %+v", report, got, err, tc.want)
				}
			}
		})
	}
}
