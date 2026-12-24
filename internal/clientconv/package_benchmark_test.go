package clientconv_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"
)

func BenchmarkConvert1Write(b *testing.B) {
	b.ReportAllocs()
	op := osd.Operation{Code: osd.Write, Length: 4096, Data: make([]byte, 4096)}
	for b.Loop() {
		got := clientconv.OSDOf[osd.Operation, osd.Reply, osd.MapBatch]().RequestOperation(op)
		if got.Code != ceph.OSDOpWrite || got.Length != op.Length || len(got.Data) != len(op.Data) {
			b.Fatal("write conversion")
		}
	}
}
