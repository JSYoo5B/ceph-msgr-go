package message

import (
	"fmt"
	"testing"
)

func BenchmarkSegmentRoundTrip(b *testing.B) {
	for _, size := range []int{0, 4 << 20} {
		b.Run(fmt.Sprintf("data=%dB", size), func(b *testing.B) {
			m := Message{Sequence: 7, Transaction: 42, Type: 1, Version: 1, Front: make([]byte, 64), Data: make([]byte, size)}
			// Only the header is serialized. The payload is borrowed.
			b.SetBytes(HeaderSize)
			b.ReportAllocs()
			for b.Loop() {
				got, err := Decode(m.Segments())
				if err != nil || got.Transaction != m.Transaction || len(got.Data) != size || len(got.Front) != len(m.Front) {
					b.Fatalf("message round trip: %v", err)
				}
			}
		})
	}
}
