package osd

import (
	"fmt"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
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

func BenchmarkPrepareEncode(b *testing.B) {
	for _, n := range []int{1, 64} {
		for _, kind := range []string{"read", "sorted", "reversed"} {
			if n == 1 && kind == "reversed" {
				continue
			}
			b.Run(fmt.Sprintf("%s/%d", kind, n), func(b *testing.B) {
				r := oracleRequest()
				r.Operations = nil
				if kind == "read" {
					for i := range n {
						r.Operations = append(r.Operations, Operation{Code: ceph.OSDOpRead, Offset: uint64(i), Length: 1})
					}
				} else {
					entries := make([]cephosd.OmapEntry, n)
					for i := range entries {
						entries[i].Key = fmt.Sprintf("key%04d", i)
					}
					if kind == "reversed" {
						slices.Reverse(entries)
					}
					r.Operations = []Operation{{Code: ceph.OSDOpOmapSetValues, Omap: cephosd.OmapInput{Entries: entries}}}
				}
				b.ReportAllocs()
				for b.Loop() {
					m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
					if err != nil || len(m.Front) == 0 || kind != "read" && len(m.Data) == 0 {
						b.Fatal("encode", err)
					}
				}
			})
		}
	}
}
