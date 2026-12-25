package transport

import (
	"bytes"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// BenchmarkCompressionRoundTrip isolates segment codecs from socket I/O.
func BenchmarkCompressionRoundTrip(b *testing.B) {
	input := bytes.Repeat([]byte("payload!"), 1<<17)
	for _, tc := range []struct {
		name   string
		method CompressionAlgorithm
	}{
		{"Snappy", CompAlgSnappy}, {"Zstd", CompAlgZstd},
	} {
		b.Run(tc.name+"/1MiB", func(b *testing.B) {
			b.SetBytes(int64(len(input)))
			b.ReportAllocs()
			for b.Loop() {
				encoded, err := compressSegment(tc.method, input)
				if err != nil {
					b.Fatal(err)
				}
				decoded, err := decompressSegment(tc.method, encoded, uint64(len(input)))
				if err != nil || !bytes.Equal(input, decoded) {
					b.Fatalf("round trip mismatch: %v", err)
				}
			}
		})
	}
}

// BenchmarkCompressedFrame measures complete CRC frame writes with a
// negotiated codec. The mixed traffic alternates small and bulk frames.
func BenchmarkCompressedFrame(b *testing.B) {
	for _, tc := range []struct {
		name   string
		method CompressionAlgorithm
	}{
		{"Snappy", CompAlgSnappy}, {"Zstd", CompAlgZstd},
	} {
		for _, kind := range []string{"compressible", "mixed", "incompressible"} {
			for _, traffic := range []struct {
				name  string
				sizes []int
			}{
				{"4KiB", []int{4 << 10}}, {"4MiB", []int{4 << 20}}, {"both", []int{4 << 10, 4 << 20}},
			} {
				b.Run(tc.name+"/"+kind+"/"+traffic.name, func(b *testing.B) {
					w := NewWriter(io.Discard, 0)
					if err := w.EnableCompression(tc.method, 0); err != nil {
						b.Fatal(err)
					}
					var frames []Frame
					var total int
					for _, size := range traffic.sizes {
						frames = append(frames, MessageFrame(message.Message{Front: make([]byte, 117), Data: compressionInput(kind, size)}))
						total += size
					}
					b.SetBytes(int64(total / len(frames)))
					b.ReportAllocs()
					for i := 0; b.Loop(); i++ {
						if err := w.Write(frames[i%len(frames)]); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
