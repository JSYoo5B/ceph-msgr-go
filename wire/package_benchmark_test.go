package wire

import (
	"fmt"
	"testing"
)

func BenchmarkBytesRoundTrip(b *testing.B) {
	for _, size := range []int{64, 4 << 20} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			payload := make([]byte, size)
			payload[size-1] = 1
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				var e Encoder
				e.Bytes(payload)
				d := NewDecoder(e.Data)
				got := d.Bytes()
				if err := d.Done(); err != nil || len(got) != size || got[size-1] != 1 {
					b.Fatalf("byte string round trip: %v", err)
				}
			}
		})
	}
}

func BenchmarkCRC(b *testing.B) {
	for _, size := range []int{64, 4 << 20} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			payload := make([]byte, size)
			want := CRC(CRC(0, payload[:size/2]), payload[size/2:])
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				if CRC(0, payload) != want {
					b.Fatal("CRC differs from incremental checksum")
				}
			}
		})
	}
}
