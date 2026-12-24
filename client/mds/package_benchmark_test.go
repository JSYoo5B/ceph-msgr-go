package mds

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func BenchmarkDecodeXattrs(b *testing.B) {
	for _, count := range []int{1, 128} {
		b.Run(fmt.Sprintf("attrs=%dx256B", count), func(b *testing.B) {
			var e wire.Encoder
			e.U32(uint32(count))
			for i := range count {
				e.String(fmt.Sprintf("user.key%d", i))
				e.Bytes(make([]byte, 256))
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(e.Data)))
			for b.Loop() {
				got, err := DecodeXattrs(e.Data)
				if err != nil || len(got) != count || len(got["user.key0"]) != 256 {
					b.Fatalf("decode attributes: %v", err)
				}
			}
		})
	}
}
