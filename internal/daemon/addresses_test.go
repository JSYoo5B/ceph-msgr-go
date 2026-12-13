package daemon

import (
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestDetachedAddressesCopiesAndNormalizesEmpty(t *testing.T) {
	if got := DetachedAddresses(nil); got != nil {
		t.Fatalf("nil input: got %v, want nil", got)
	}
	if got := DetachedAddresses([]ceph.Address{}); got != nil {
		t.Fatalf("empty input: got %v, want nil", got)
	}
	source := []ceph.Address{{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}
	got := DetachedAddresses(source)
	source[0].Nonce = 8
	if len(got) != 1 || got[0].Nonce != 7 {
		t.Fatalf("copy follows its source: %v", got)
	}
}
