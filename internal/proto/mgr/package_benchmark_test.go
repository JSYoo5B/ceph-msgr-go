package mgr

import (
	"fmt"
	"testing"
)

func BenchmarkDecodeDigest(b *testing.B) {
	for _, n := range []int{128, 64 << 10} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			m, err := EncodeMonMgrDigest([]byte("{}"), make([]byte, n), 0)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(m.Front)))
			for b.Loop() {
				got, err := DecodeDigest(m, 0)
				if err != nil || len(got.Health) != n || len(got.MonStatus) != 2 {
					b.Fatal("digest", err)
				}
			}
		})
	}
}
