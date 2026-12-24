package osd

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func BenchmarkEncodeWrite(b *testing.B) {
	for _, n := range []int{4096, 4 << 20} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			r := oracleRequest()
			r.Operations = []Operation{{Code: ceph.OSDOpWrite, Length: uint64(n), Data: make([]byte, n)}}
			b.SetBytes(int64(n))
			for b.Loop() {
				m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
				if err != nil || m.Version != 6 || len(m.Data) != n {
					b.Fatal("write request", err)
				}
			}
		})
	}
}
