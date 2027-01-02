package transport

import (
	"bytes"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The frame limit bounds the frame before compression in both directions: a
// frame that does not shrink is sent uncompressed, and a peer's compressed
// frame may exceed the limit onwire by what its codec adds.
func TestFrameLimitBoundsTheUncompressedFrame(t *testing.T) {
	const limit = 1 << 20
	for _, method := range SupportedCompressionMethods {
		segs := [][]byte{compressionInput("incompressible", message.HeaderSize), nil, compressionInput("incompressible", limit-message.HeaderSize)}
		var b bytes.Buffer
		w := NewWriter(&b, limit)
		if err := w.EnableCompression(method); err != nil {
			t.Fatal(err)
		}
		if err := w.Write(Frame{Tag: Message, Segments: segs}); err != nil {
			t.Fatalf("method %d: incompressible frame at the limit: %v", method, err)
		}
		if b.Bytes()[flagsOffset]&FrameEarlyDataCompressed != 0 {
			t.Errorf("method %d: a frame that did not shrink is flagged compressed", method)
		}
		r := NewReader(&b, limit)
		if err := r.EnableCompression(method); err != nil {
			t.Fatal(err)
		}
		if f, err := r.Read(); err != nil || !bytes.Equal(f.Segments[2], segs[2]) {
			t.Fatalf("method %d: read %v", method, err)
		}
		if err := w.Write(Frame{Tag: Message, Segments: [][]byte{make([]byte, limit+1)}}); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("method %d: compressible frame over the limit: %v", method, err)
		}
	}
}

// A stock peer compresses without comparing sizes, so its frame at the
// limit is larger onwire.
func TestReaderAdmitsAPeersIncompressibleFrameAtTheLimit(t *testing.T) {
	const limit = 1 << 20
	for _, method := range SupportedCompressionMethods {
		segs := [][]byte{compressionInput("incompressible", message.HeaderSize), nil, compressionInput("incompressible", limit-message.HeaderSize)}
		compressed, err := compressSegments(method, segs)
		if err != nil {
			t.Fatal(err)
		}
		if total := segmentsTotal(compressed); total <= limit || len(compressed[1]) != 0 {
			t.Errorf("method %d: compressed segments %d bytes, empty one %d", method, total, len(compressed[1]))
		}
		f, _, err := readAllocating(t, method, compressedCRCFrame(t, compressed...), limit)
		if err != nil || !bytes.Equal(f.Segments[2], segs[2]) {
			t.Errorf("method %d: peer's compressed frame at the limit: %v", method, err)
		}
	}
}
