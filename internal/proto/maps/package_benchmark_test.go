package maps

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
)

func BenchmarkDecodeOSDMessage(b *testing.B) {
	for _, n := range []int{4096, 1 << 20} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			input := cephmaps.OSDMessage{FSID: ceph.FSID{1}, OldestMap: 1, NewestMap: 1,
				FullMaps: []cephmaps.OSDBlob{{Epoch: 1, Data: make([]byte, n)}}}
			m, err := EncodeOSDMessage(input, 0)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(m.Front)))
			for b.Loop() {
				got, err := DecodeOSDMessage(m, 0)
				if err != nil || len(got.FullMaps) != 1 || len(got.FullMaps[0].Data) != n {
					b.Fatal("full map", err)
				}
			}
		})
	}
}
