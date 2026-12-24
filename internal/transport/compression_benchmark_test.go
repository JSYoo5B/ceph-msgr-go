package transport

import (
	"bytes"
	"testing"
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
