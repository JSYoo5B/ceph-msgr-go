package codec

import (
	"fmt"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func BenchmarkDecodeAddresses(b *testing.B) {
	for _, n := range []int{1, 4} {
		b.Run(fmt.Sprintf("%dAddresses", n), func(b *testing.B) {
			b.ReportAllocs()
			addresses := make([]ceph.Address, n)
			for i := range addresses {
				addresses[i] = ceph.Address{Type: 2, Nonce: uint32(i), Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}
			}
			var e wire.Encoder
			EncodeAddresses(&e, addresses)
			b.SetBytes(int64(len(e.Data)))
			for b.Loop() {
				d := wire.NewDecoder(e.Data)
				got := DecodeAddresses(d)
				if d.Done() != nil || len(got) != n || got[n-1] != addresses[n-1] {
					b.Fatal("address vector", d.Err())
				}
			}
		})
	}
}
