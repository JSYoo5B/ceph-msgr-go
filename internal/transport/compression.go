// The Go implementation of msgr2.1 compression is independent.
// Wire behaviour was determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc, frames_v2.h,
// frames_v2.cc, compression_onwire.cc, src/msg/compressor_registry.cc
// and the Compressor plugins.
//
// The dialer offers its configured methods in CompressionRequest only on
// CRC connections whose peer banner advertises compression; secure connections
// send is_compress=0 with no methods (messenger.Dial). Once a
// method is negotiated, the writer tries each nonempty segment separately
// for frames of at least compMin bytes. Only a smaller total is sent compressed.
// In that case the preamble carries the compressed lengths and
// FrameEarlyDataCompressed, and compression runs before CRC or encryption;
// the reader decompresses after them and bounds the decompressed total by its
// frame limit. Each segment's declared original length (the snappy varint or
// the zstd prefix) is checked against the frame limit still unused before any
// output is allocated, and the codec cannot produce more than that length. Both kinds of frame
// can share one connection. The on-wire payload is the codec plugin's output with no
// added framing.
//
// Limits: zlib (whose format depends on compressor_zlib_winsize) and
// secure-mode compression are not implemented.
// The pinned MON and OSD declined CLIENT offers. The stock OSD with
// ms_osd_compress_mode=force and a Go OSD exchanged Snappy and Zstd compressed CRC
// front and back heartbeats in both directions with each side dialing.
// The stock OSD acknowledged a Go cluster map share with each codec.
// Stock defaults left those connections uncompressed.

package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

// CompressionAlgorithm numbers match Ceph's Compressor::CompressionAlgorithm
// (src/compressor/Compressor.h): the id the client lists in CompressionRequest
// and the server echoes in CompressionDone.
type CompressionAlgorithm uint32

const (
	CompAlgNone   CompressionAlgorithm = 0
	CompAlgSnappy CompressionAlgorithm = 1
	CompAlgZlib   CompressionAlgorithm = 2
	CompAlgZstd   CompressionAlgorithm = 3
	CompAlgLZ4    CompressionAlgorithm = 4
	CompAlgBrotli CompressionAlgorithm = 5
)

// SupportedCompressionMethods lists the implemented pure-Go wire codecs.
// The dialing policy chooses which methods to offer and in what order.
var SupportedCompressionMethods = []CompressionAlgorithm{CompAlgZstd, CompAlgSnappy}

// compressionSupported reports whether the negotiated method has a codec here.
func compressionSupported(method CompressionAlgorithm) bool {
	return method == CompAlgSnappy || method == CompAlgZstd
}

// CompressionSupported reports whether this client can use the method a server
// selected in CompressionDone.
func CompressionSupported(method CompressionAlgorithm) bool { return compressionSupported(method) }

// ErrCompression marks a compression or decompression failure. A decode failure
// is a framing error from the caller's point of view. Messenger declares the
// public kind it matches (ErrorKinds).
var ErrCompression error = &connectionError{msg: "ceph messenger: compression"}

// defaultCompressMinSize is the smallest total segment size this client
// tries to compress; smaller frames go onwire uncompressed (flag clear). It is a
// local efficiency choice — the peer accepts uncompressed frames regardless.
const defaultCompressMinSize = 512

// EnableCompression records the negotiated method for Write to try on
// eligible frames. Called once, after CompressionDone, on CRC-mode connections.
func (w *Writer) EnableCompression(method CompressionAlgorithm, minSize int) error {
	if w.err != nil || w.comp != CompAlgNone {
		return errors.New("ceph messenger: invalid compression transition")
	}
	if !compressionSupported(method) {
		return fmt.Errorf("%w: unsupported method %d", ErrCompression, method)
	}
	if minSize <= 0 {
		minSize = defaultCompressMinSize
	}
	w.comp, w.compMin = method, minSize
	return nil
}

// EnableCompression records the negotiated method so received frames flagged
// compressed are decompressed with it.
func (r *Reader) EnableCompression(method CompressionAlgorithm) error {
	if r.err != nil || r.comp != CompAlgNone {
		return errors.New("ceph messenger: invalid compression transition")
	}
	if !compressionSupported(method) {
		return fmt.Errorf("%w: unsupported method %d", ErrCompression, method)
	}
	r.comp = method
	return nil
}

func segmentsTotal(segs [][]byte) uint64 {
	var total uint64
	for _, s := range segs {
		total += uint64(len(s))
	}
	return total
}

// compressSegments compresses each segment. An empty one stays empty, as in
// the frames a stock peer assembles.
func compressSegments(method CompressionAlgorithm, segs [][]byte) ([][]byte, error) {
	out := make([][]byte, len(segs))
	for i, s := range segs {
		if len(s) == 0 {
			continue
		}
		c, err := compressSegment(method, s)
		if err != nil {
			return nil, err
		}
		out[i] = c
	}
	return out, nil
}

// compressedLimit bounds the onwire total of a compressed frame whose
// decompressed total is within limit. A peer may compress a frame that does
// not shrink: allow a sixth plus 32 bytes per segment for snappy,
// or a sixth plus 96 for zstd including the length prefix. A frame has at
// most four segments.
func compressedLimit(limit uint32) uint64 {
	return uint64(limit) + uint64(limit)/6 + 4*96
}

// decompressFrame decompresses each segment in place when flags marks the frame
// compressed. A compressed frame without a negotiated codec is a framing error;
// one whose declared or decompressed total exceeds the reader's limit fails
// with wire.ErrLimit before the excess is allocated.
func (r *Reader) decompressFrame(f *Frame, flags byte) error {
	if flags&FrameEarlyDataCompressed == 0 {
		return nil
	}
	if !compressionSupported(r.comp) {
		return fmt.Errorf("%w: compressed frame with no negotiated codec", message.ErrFrame)
	}
	var total uint64
	for i := range f.Segments {
		if len(f.Segments[i]) == 0 {
			continue
		}
		d, err := decompressSegment(r.comp, f.Segments[i], uint64(r.limit)-total)
		if errors.Is(err, wire.ErrLimit) {
			return err
		}
		if err != nil {
			return fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		total += uint64(len(d))
		f.Segments[i] = d
	}
	return nil
}

// One shared zstd encoder and decoder serve every connection. EncodeAll and
// DecodeAll are safe for concurrent use and run on the calling goroutine, so no
// streaming writer fans a frame across goroutines (msgr frames are small). The
// decoder's window is bounded, and DecodeAll never decodes past the capacity of
// the destination, which decompressSegment sizes from the checked prefix.
var (
	zstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
		return zstd.NewWriter(nil,
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderLevel(zstd.SpeedDefault))
	})
	zstdDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
		return zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxWindow(16<<20),
			zstd.WithDecodeAllCapLimit(true))
	})
	// zstdLarge admits one large segment at a time. The encoder runs one call
	// at a time anyway, and a caller that has yet to run holds no output.
	zstdLarge sync.Mutex
)

const (
	// zstdSampleMin is the smallest segment worth sampling. Below it the
	// samples cost more than the growth they avoid.
	zstdSampleMin  = 256 << 10
	zstdSampleSize = 4 << 10
)

// zstdCapacity sizes the output for src. Half of src covers data that
// compresses well. The encoder otherwise grows its output block by block and
// allocates several times the segment, so a large segment whose start, middle
// and end do not halve gets the full bound at once. The choice affects
// allocation only, never the encoded bytes.
func zstdCapacity(encoder *zstd.Encoder, src []byte) int {
	if len(src) < zstdSampleMin {
		return len(src) / 2
	}
	var encoded int
	buf := make([]byte, 0, encoder.MaxEncodedSize(zstdSampleSize))
	last := len(src) - zstdSampleSize
	for _, start := range [...]int{0, last / 2, last} {
		encoded += len(encoder.EncodeAll(src[start:start+zstdSampleSize], buf))
	}
	if encoded > 3*zstdSampleSize/2 {
		return encoder.MaxEncodedSize(len(src))
	}
	return len(src) / 2
}

// compressSegment returns the onwire bytes for one segment under method,
// matching the Ceph Compressor plugin's compress() output exactly.
func compressSegment(method CompressionAlgorithm, src []byte) ([]byte, error) {
	switch method {
	case CompAlgSnappy:
		// Raw snappy block format: self-describing (leading varint length),
		// no extra prefix (SnappyCompressor.h).
		return snappy.Encode(nil, src), nil
	case CompAlgZstd:
		// ZstdCompressor: a 4-byte little-endian original length, then a
		// standard zstd frame.
		encoder, err := zstdEncoder()
		if err != nil {
			return nil, fmt.Errorf("%w: zstd encoder: %w", ErrCompression, err)
		}
		if len(src) >= zstdSampleMin {
			zstdLarge.Lock()
			defer zstdLarge.Unlock()
		}
		out := make([]byte, 0, 4+zstdCapacity(encoder, src))
		out = binary.LittleEndian.AppendUint32(out, uint32(len(src)))
		return encoder.EncodeAll(src, out), nil
	default:
		return nil, fmt.Errorf("%w: unsupported method %d", ErrCompression, method)
	}
}

// decompressSegment reverses compressSegment for one received segment. The
// segment's declared original length must not exceed max, and is checked
// before the output buffer is allocated; a larger declaration is wire.ErrLimit.
func decompressSegment(method CompressionAlgorithm, src []byte, max uint64) ([]byte, error) {
	switch method {
	case CompAlgSnappy:
		want, err := snappy.DecodedLen(src)
		if err != nil {
			return nil, fmt.Errorf("%w: snappy: %w", ErrCompression, err)
		}
		if uint64(want) > max {
			return nil, wire.ErrLimit
		}
		out, err := snappy.Decode(make([]byte, want), src)
		if err != nil {
			return nil, fmt.Errorf("%w: snappy: %w", ErrCompression, err)
		}
		return out, nil
	case CompAlgZstd:
		if len(src) < 4 {
			return nil, fmt.Errorf("%w: zstd segment shorter than its length prefix", ErrCompression)
		}
		want := binary.LittleEndian.Uint32(src)
		if uint64(want) > max {
			return nil, wire.ErrLimit
		}
		decoder, err := zstdDecoder()
		if err != nil {
			return nil, fmt.Errorf("%w: zstd decoder: %w", ErrCompression, err)
		}
		out, err := decoder.DecodeAll(src[4:], make([]byte, 0, want))
		if err != nil {
			return nil, fmt.Errorf("%w: zstd: %w", ErrCompression, err)
		}
		if uint32(len(out)) != want {
			return nil, fmt.Errorf("%w: zstd length %d differs from the prefix %d", ErrCompression, len(out), want)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: unsupported method %d", ErrCompression, method)
	}
}
