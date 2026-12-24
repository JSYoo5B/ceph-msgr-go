package mon

import (
	"fmt"
	"testing"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
)

func BenchmarkDecodeKVData(b *testing.B) {
	for _, n := range []int{1, 1024} {
		b.Run(fmt.Sprintf("%dEntries", n), func(b *testing.B) {
			b.ReportAllocs()
			entries := make([]cephmon.KVEntry, n)
			for i := range entries {
				entries[i] = cephmon.KVEntry{Key: fmt.Sprintf("key-%04d", i), Value: make([]byte, 128)}
			}
			m, err := EncodeKVData(cephmon.KVData{Version: 1, Entries: entries}, 0)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(m.Front)))
			for b.Loop() {
				got, err := DecodeKVData(m, 0)
				if err != nil || len(got.Entries) != n || got.Entries[n-1].Key != entries[n-1].Key {
					b.Fatal("key-value data", err)
				}
			}
		})
	}
}
