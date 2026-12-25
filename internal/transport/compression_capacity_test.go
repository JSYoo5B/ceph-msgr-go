package transport

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

// compressionInput returns size bytes that compress well, not at all, or
// halfway because random and zero 64 KiB extents alternate.
func compressionInput(kind string, size int) []byte {
	data := make([]byte, size)
	if kind == "compressible" {
		return data
	}
	source := rand.NewPCG(17, 41)
	for i := 0; i+8 <= size; i += 8 {
		if kind == "incompressible" || i/(64<<10)%2 == 0 {
			binary.LittleEndian.PutUint64(data[i:], source.Uint64())
		}
	}
	return data
}

// TestZstdCapacity checks that sizing changes neither the encoding nor the
// round trip, and that a large segment never regrows past its bound.
func TestZstdCapacity(t *testing.T) {
	encoder, err := zstdEncoder()
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"compressible", "mixed", "incompressible"} {
		for _, size := range []int{1, 512, 4096, zstdSampleMin - 1, zstdSampleMin, zstdSampleMin + 1, 1 << 20} {
			src := compressionInput(kind, size)
			out, err := compressSegment(CompAlgZstd, src)
			if err != nil {
				t.Fatal(err)
			}
			want := binary.LittleEndian.AppendUint32(nil, uint32(size))
			if want = encoder.EncodeAll(src, want); !bytes.Equal(out, want) {
				t.Fatalf("%s/%d: capacity changed the encoding", kind, size)
			}
			back, err := decompressSegment(CompAlgZstd, out, uint64(size))
			if err != nil || !bytes.Equal(back, src) {
				t.Fatalf("%s/%d: round trip: %v", kind, size, err)
			}
			if size < zstdSampleMin {
				continue
			}
			capacity := zstdCapacity(encoder, src)
			if full := encoder.MaxEncodedSize(size); kind == "compressible" && capacity != size/2 ||
				kind == "incompressible" && (capacity != full || len(out) > 4+full) {
				t.Fatalf("%s/%d: capacity %d for %d encoded bytes", kind, size, capacity, len(out))
			}
		}
	}
}
