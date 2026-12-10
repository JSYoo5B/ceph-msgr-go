package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"runtime"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
	"github.com/klauspost/compress/snappy"
)

// compressedCRCFrame assembles a CRC-mode frame whose segments are already
// onwire (compressed) bytes and whose preamble carries the compressed flag, as
// a hostile peer could send them after CompressionDone.
func compressedCRCFrame(t testing.TB, segs ...[]byte) []byte {
	t.Helper()
	p, err := buildPreamble(Message, segs, nil, 1<<30, FrameEarlyDataCompressed)
	if err != nil {
		t.Fatal(err)
	}
	out := append(p, segs[0]...)
	out = binary.LittleEndian.AppendUint32(out, wire.CRC(^uint32(0), segs[0]))
	if len(segs) > 1 {
		for _, seg := range segs[1:] {
			out = append(out, seg...)
		}
		out = append(out, 0x0e)
		for i := 1; i < 4; i++ {
			var crc uint32
			if i < len(segs) {
				crc = wire.CRC(^uint32(0), segs[i])
			}
			out = binary.LittleEndian.AppendUint32(out, crc)
		}
	}
	return out
}

// readAllocating reads one frame and reports how many bytes the read
// allocated, so a test can show a refused frame was refused before its
// declared size was allocated.
func readAllocating(t *testing.T, method CompressionAlgorithm, onwire []byte, limit uint32) (Frame, error, uint64) {
	t.Helper()
	r := NewReader(bytes.NewReader(onwire), limit)
	if err := r.EnableCompression(method); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f, err := r.Read()
	runtime.ReadMemStats(&after)
	return f, err, after.TotalAlloc - before.TotalAlloc
}

// A compressed segment's declared original length (zstd's 4-byte prefix,
// snappy's leading varint) is untrusted. One above the reader's frame limit
// is refused with wire.ErrLimit before any buffer of that size is allocated.
func TestCompressedSegmentDeclaredLengthIsBoundedBeforeAllocation(t *testing.T) {
	const limit = 1 << 20
	zstdSeg, err := compressSegment(CompAlgZstd, []byte("short"))
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(zstdSeg, 0xffffffff)
	// A snappy block declaring 0xffffffff bytes followed by one literal byte.
	snappySeg := append(binary.AppendUvarint(nil, 0xffffffff), 0x00, 'x')
	if n, err := snappy.DecodedLen(snappySeg); err != nil || n != 0xffffffff {
		t.Fatalf("snappy test block declares %d (%v)", n, err)
	}
	for _, tc := range []struct {
		name   string
		method CompressionAlgorithm
		seg    []byte
	}{
		{"zstd", CompAlgZstd, zstdSeg},
		{"snappy", CompAlgSnappy, snappySeg},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err, allocated := readAllocating(t, tc.method, compressedCRCFrame(t, tc.seg), limit)
			if !errors.Is(err, wire.ErrLimit) {
				t.Fatalf("declared 4 GiB segment: got %v, want wire.ErrLimit", err)
			}
			if allocated > 4*limit {
				t.Fatalf("refusal allocated %d bytes", allocated)
			}
		})
	}
}

// A zstd segment whose prefix understates the frame it carries cannot make the
// decoder grow past the declared length: decoding stops at the prefix instead
// of allocating the real (larger) content and comparing afterwards.
func TestZstdSegmentCannotDecodePastItsPrefix(t *testing.T) {
	payload := bytes.Repeat([]byte{0}, 8<<20)
	seg, err := compressSegment(CompAlgZstd, payload)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(seg, 16)
	_, err, allocated := readAllocating(t, CompAlgZstd, compressedCRCFrame(t, seg), 16<<20)
	if !errors.Is(err, message.ErrFrame) || !errors.Is(err, ErrCompression) {
		t.Fatalf("understated zstd prefix: got %v, want a compression framing error", err)
	}
	if allocated > 1<<20 {
		t.Fatalf("understated prefix decoded %d bytes past its 16-byte declaration", allocated)
	}
}

// The frame limit bounds the sum of the decompressed segments, not each
// segment alone: the later segment may only use what the earlier ones left.
func TestCompressedFrameTotalIsBoundedAcrossSegments(t *testing.T) {
	const limit = 1 << 20
	for _, method := range SupportedCompressionMethods {
		seg, err := compressSegment(method, bytes.Repeat([]byte("a"), limit*3/4))
		if err != nil {
			t.Fatal(err)
		}
		_, err, _ = readAllocating(t, method, compressedCRCFrame(t, seg), limit)
		if err != nil {
			t.Fatalf("method %d: one segment within the limit: %v", method, err)
		}
		_, err, allocated := readAllocating(t, method, compressedCRCFrame(t, seg, seg), limit)
		if !errors.Is(err, wire.ErrLimit) {
			t.Fatalf("method %d: two segments over the limit: got %v, want wire.ErrLimit", method, err)
		}
		if allocated > 2*limit {
			t.Fatalf("method %d: refusal allocated %d bytes", method, allocated)
		}
	}
}
