package daemoncore

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
)

func BenchmarkDecodeMapVersion1Reply(b *testing.B) {
	m, err := mon.EncodeMonGetVersionReply(7, 42, 1, 4096)
	if err != nil {
		b.Fatal(err)
	}
	m.Transaction = 7
	b.SetBytes(int64(len(m.Front)))
	b.ReportAllocs()
	for b.Loop() {
		got, err := DecodeMonitorReply(m, 4096)
		if err != nil || got.MapVersion == nil || got.MapVersion.Newest != 42 || got.MapVersion.Oldest != 1 {
			b.Fatalf("unexpected map version %v, error %v", got.MapVersion, err)
		}
	}
}
