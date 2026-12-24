package osd

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
)

func BenchmarkEncodeMapShare(b *testing.B) {
	for _, n := range []int{4096, 1 << 20} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			share := MapShare{FSID: ceph.FSID{1}, OldestMap: 1, NewestMap: 8,
				FullMaps: []cephmaps.OSDBlob{{Epoch: 8, Data: make([]byte, n)}}}
			b.SetBytes(int64(n))
			b.ReportAllocs()
			for b.Loop() {
				m, err := share.encode(osdMapEnvelopeFeatures, 2<<20)
				if err != nil || m.Type != ceph.OSDMapMessage || len(m.Front) <= n {
					b.Fatalf("unexpected map type %d, size %d, error %v", m.Type, len(m.Front), err)
				}
			}
		})
	}
}
