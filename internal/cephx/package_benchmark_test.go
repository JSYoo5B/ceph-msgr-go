package cephx

import (
	"fmt"
	"testing"
)

func BenchmarkOpenAES256K(b *testing.B) {
	for _, n := range []int{64, 4096} {
		b.Run(fmt.Sprintf("%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			key := rfcKey(b)
			payload := make([]byte, n)
			payload[n-1] = 1
			sealed, err := key.Seal(0, payload)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(n))
			for b.Loop() {
				got, err := key.Open(0, sealed)
				if err != nil || len(got) != n || got[n-1] != 1 {
					b.Fatal("open payload", err)
				}
			}
		})
	}
}
