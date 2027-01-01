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

func BenchmarkCompressedRead(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"4KiB", 4096}, {"1MiB", 1 << 20}} {
		b.Run(tc.name, func(b *testing.B) {
			var stream bytes.Buffer
			w := NewWriter(&stream, 0)
			if err := w.EnableCompression(CompAlgZstd, 0); err != nil {
				b.Fatal(err)
			}
			data := bytes.Repeat([]byte("abcd"), tc.size/4)
			if err := w.Write(MessageFrame(message.Message{Data: data})); err != nil {
				b.Fatal(err)
			}
			var input bytes.Reader
			r := NewReader(&input, 0)
			if err := r.EnableCompression(CompAlgZstd); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			for b.Loop() {
				input.Reset(stream.Bytes())
				f, err := r.Read()
				if err != nil || !bytes.Equal(f.Segments[3], data) {
					b.Fatal("compressed data mismatch", err)
				}
			}
		})
	}
}

func BenchmarkZstdParallel(b *testing.B) {
	data := bytes.Repeat([]byte("parallel"), 8192)
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p, err := compressSegment(CompAlgZstd, data)
			if err != nil {
				b.Error(err)
				return
			}
			got, err := decompressSegment(CompAlgZstd, p, uint64(len(data)))
			if err != nil || !bytes.Equal(got, data) {
				b.Error("parallel round trip", err)
				return
			}
		}
	})
}
