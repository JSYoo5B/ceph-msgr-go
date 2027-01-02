package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Frame numbers were determined from Ceph v20.2.4 src/msg/async/frames_v2.h
// (commit 7f793731f1b39eb4f465e960113d2363c311b964).

// Tag identifies the payload of an msgr2.1 frame. Directions below
// are relative to the connecting endpoint.
type Tag uint8

const (
	// Hello (banner exchange) is sent and received with entity type and socket address.
	Hello Tag = iota + 1
	// AuthRequest (authentication) is sent with the authentication method and mode offer.
	AuthRequest
	// AuthBadMethod (authentication) is received with the authentication refusal code.
	AuthBadMethod
	// AuthReplyMore (authentication) is received with a challenge.
	AuthReplyMore
	// AuthRequestMore (authentication) is sent with a challenge response.
	AuthRequestMore
	// AuthDone (authentication) is received with the selected mode and authenticated identity.
	AuthDone
	// AuthSignature (authentication) is sent and received with a transcript signature.
	AuthSignature
	// ClientIdent (identification) is sent with the connecting endpoint and its features.
	ClientIdent
	// ServerIdent (identification) is received with the accepting endpoint and its features.
	ServerIdent
	// IdentMissingFeatures (identification) is received with unmet feature requirements.
	IdentMissingFeatures
	// SessionReconnect (resume) is sent with session cookies to request resumption.
	SessionReconnect
	// SessionReset (resume) is received with a full or partial reset indication.
	SessionReset
	// SessionRetry (resume) is received to request a higher connect sequence.
	SessionRetry
	// SessionRetryGlobal (resume) is received to request a higher global sequence.
	SessionRetryGlobal
	// SessionReconnectOK (resume) is received with the receive sequence on successful resumption.
	SessionReconnectOK
	// Wait (resume) is received to defer SESSION_RECONNECT. It can also
	// answer CLIENT_IDENT during identification.
	Wait
	// Message (established) is sent and received with a message header and payload segments.
	Message
	// Keepalive (established) is sent and received with a timestamp probe.
	Keepalive
	// KeepaliveAck (established) is received and sent to echo a probe timestamp.
	KeepaliveAck
	// Ack (established) is sent and received with receive sequence progress.
	Ack
	// CompressionRequest (post-auth) is sent with a compression offer.
	CompressionRequest
	// CompressionDone (post-auth) is received with the compression selection.
	CompressionDone
)

// FrameEarlyDataCompressed is the preamble flag bit (msgr2.1
// FRAME_EARLY_DATA_COMPRESSED) that marks a frame whose segments are each
// compressed with the negotiated method.
const FrameEarlyDataCompressed byte = 0x1

// ErrCRC and ErrAborted are frame-layer sentinels; messenger declares the
// public kinds they match (ErrorKinds).
var (
	ErrCRC     error = &connectionError{msg: "ceph messenger: CRC mismatch"}
	ErrAborted error = &connectionError{msg: "ceph messenger: aborted frame"}
)

// Frame carries one tag, one to four segments and their alignment hints.
type Frame struct {
	Tag       Tag
	Segments  [][]byte
	Alignment []uint16
}

// Reader owns the inbound frame state for one stream. Use it serially.
type Reader struct {
	input  io.Reader
	limit  uint32
	crypto *gcmState
	comp   CompressionAlgorithm
	err    error
	// scratch holds the fixed fields of the frame being read. Nothing
	// returned to the caller refers to it.
	scratch [secureHeadSize]byte
}

// secureHeadSize covers the preamble, the inline part of the first segment
// and the authentication tag that open a secure frame.
const (
	preambleSize       = 32
	maxSegments        = 4
	descriptorSize     = 6
	descriptorsOffset  = 2
	flagsOffset        = descriptorsOffset + maxSegments*descriptorSize
	checksumSize       = 4
	checksumOffset     = preambleSize - checksumSize
	crcEpilogueSize    = 1 + (maxSegments-1)*checksumSize
	crcBulkThreshold   = 256 << 10
	secureInlineSize   = 48
	secureTagSize      = 16
	secureEpilogueSize = 16
	secureHeaderSize   = preambleSize + secureInlineSize
	secureHeadSize     = secureHeaderSize + secureTagSize
)

// maxFrameScratch bounds the storage a Writer keeps between frames. It covers
// acknowledgements, keepalives and small requests. Larger frames
// use storage of their own, so a burst cannot raise what an idle connection
// retains.
const maxFrameScratch = 1024

// Writer owns the outbound frame state for one stream. Use it serially.
type Writer struct {
	output io.Writer
	limit  uint32
	crypto *gcmState
	comp   CompressionAlgorithm

	err      error
	preamble [preambleSize]byte
	// scratch keeps the last small on-wire frame. The output must not retain
	// it after Write, as io.Writer requires.
	scratch []byte
	joined  joinedFrames
}

// assemble returns n bytes for one on-wire frame, valid until the next frame.
// Clear reused secure storage so all padding starts at zero.
func (w *Writer) assemble(n int) []byte {
	if w.joined.active {
		out := w.joined.next(n)
		if w.crypto != nil {
			clear(out)
		}
		return out
	}
	if n > maxFrameScratch {
		return make([]byte, n)
	}
	if cap(w.scratch) < n {
		// Grow in powers of two so varying small sizes settle quickly.
		w.scratch = make([]byte, 1<<bits.Len(uint(n-1)))
	}
	out := w.scratch[:n]
	if w.crypto != nil {
		clear(out)
	}
	return out
}

// NewReader reads frames from r. A zero limit selects wire.DefaultLimit.
func NewReader(r io.Reader, limit uint32) *Reader {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	return &Reader{input: r, limit: limit}
}

// NewWriter writes frames to w. A zero limit selects wire.DefaultLimit.
func NewWriter(w io.Writer, limit uint32) *Writer {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	return &Writer{output: w, limit: limit}
}

// SetLimit replaces the frame bound of an idle reader, as an acceptor does
// when an authenticated session leaves its smaller pre-authentication bound.
func (r *Reader) SetLimit(limit uint32) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	r.limit = limit
}

// CheckSize checks the total logical segment length before compression.
func (w *Writer) CheckSize(size uint64) error {
	if size > uint64(w.limit) {
		return wire.ErrLimit
	}
	return nil
}

// SetLimit replaces the frame bound of an idle writer.
func (w *Writer) SetLimit(limit uint32) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	w.limit = limit
}

// trailingSegments returns the number of segments to transmit, dropping empty
// trailing segments as Ceph does (always keeping at least the first).
func trailingSegments(segs [][]byte) int {
	n := len(segs)
	for n > 1 && len(segs[n-1]) == 0 {
		n--
	}
	return n
}

// buildPreamble encodes the 32-byte preamble in p for the given onwire segments
// (already compressed when flags marks it). The caller has dropped trailing
// empty segments.
func buildPreamble(p *[preambleSize]byte, tag Tag, segs [][]byte, align []uint16, limit uint32, flags byte) error {
	n := len(segs)
	if tag < Hello || tag > CompressionDone || n < 1 || n > maxSegments {
		return message.ErrFrame
	}
	*p = [preambleSize]byte{}
	p[0], p[1] = byte(tag), byte(n)
	var total uint64
	for i, seg := range segs {
		total += uint64(len(seg))
		if total > uint64(limit) {
			return wire.ErrLimit
		}
		binary.LittleEndian.PutUint32(p[descriptorsOffset+i*descriptorSize:], uint32(len(seg)))
		alignment := uint16(8)
		if i < len(align) {
			alignment = align[i]
		}
		binary.LittleEndian.PutUint16(p[descriptorsOffset+4+i*descriptorSize:], alignment)
	}
	p[flagsOffset] = flags
	binary.LittleEndian.PutUint32(p[checksumOffset:], wire.CRC(0, p[:checksumOffset]))
	return nil
}

func parsePreamble(p []byte, limit uint32) (Frame, [maxSegments]uint32, byte, error) {
	var f Frame
	var sizes [maxSegments]uint32
	if len(p) != preambleSize {
		return f, sizes, 0, message.ErrFrame
	}
	if wire.CRC(0, p[:checksumOffset]) != binary.LittleEndian.Uint32(p[checksumOffset:]) {
		return f, sizes, 0, ErrCRC
	}
	n := int(p[1])
	f.Tag = Tag(p[0])
	flags := p[flagsOffset]
	if n < 1 || n > maxSegments || f.Tag < Hello || f.Tag > CompressionDone || p[flagsOffset+1] != 0 || flags&^FrameEarlyDataCompressed != 0 {
		return f, sizes, 0, message.ErrFrame
	}
	// The segment list and its alignment live as long as the frame does.
	fields := new(struct {
		segments  [maxSegments][]byte
		alignment [maxSegments]uint16
	})
	f.Alignment = fields.alignment[:n:n]
	var total uint64
	for i := 0; i < maxSegments; i++ {
		size := binary.LittleEndian.Uint32(p[descriptorsOffset+i*descriptorSize:])
		align := binary.LittleEndian.Uint16(p[descriptorsOffset+4+i*descriptorSize:])
		if i >= n {
			if size != 0 || align != 0 {
				return f, sizes, 0, message.ErrFrame
			}
			continue
		}
		sizes[i], f.Alignment[i] = size, align
		total += uint64(size)
	}
	bound := uint64(limit)
	if flags&FrameEarlyDataCompressed != 0 {
		bound = compressedLimit(limit)
	}
	if total > bound {
		return f, sizes, 0, wire.ErrLimit
	}
	if n > 1 && sizes[n-1] == 0 {
		return f, sizes, 0, message.ErrFrame
	}
	f.Segments = fields.segments[:n:n]
	return f, sizes, flags, nil
}

// Write sends one bounded frame synchronously, after any held frames. A stream
// failure is terminal.
func (w *Writer) Write(f Frame) error {
	if w.err != nil {
		return w.err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	segs, err := w.prepare(f)
	if err != nil {
		return err
	} // Nothing has been transmitted or sealed.
	var out []byte
	if n := len(segs); w.crypto == nil && n > 1 && len(segs[n-1]) >= crcBulkThreshold {
		// Keep small frames in one write. For bulk data the synchronous
		// writer can borrow the last segment until the epilogue is sent.
		prefix := segs[:n-1]
		out = crcPrefix(w.assemble(crcFrameSize(prefix))[:0], w.preamble[:], prefix)
		if err = WriteFull(w.output, out); err == nil {
			err = WriteFull(w.output, segs[n-1])
		}
		out = crcEpilogue(out[:0], segs)
	} else {
		out, err = w.encode(segs)
	}

	if err == nil {
		err = WriteFull(w.output, out)
	}
	if err != nil {
		w.err = err
	} // Nonces/partial writes cannot be rolled back.
	return err
}

// prepare validates f, compresses its segments if that helps and builds the
// preamble. It returns the segments to put on the wire.
func (w *Writer) prepare(f Frame) ([][]byte, error) {
	if f.Tag < Hello || f.Tag > CompressionDone || len(f.Segments) < 1 || len(f.Segments) > 4 {
		return nil, message.ErrFrame
	}
	segs := f.Segments[:trailingSegments(f.Segments)]
	var flags byte
	total := segmentsTotal(segs)
	if err := w.CheckSize(total); err != nil {
		return nil, err
	}
	// Compression runs before CRC and encryption (Ceph asm_compress). It is
	// only enabled on CRC-mode connections for now, so w.crypto is nil here.
	if w.comp != CompAlgNone && w.crypto == nil && total >= defaultCompressMinSize {
		compressed, err := compressSegments(w.comp, segs)
		if err != nil {
			return nil, err
		}
		// A frame that does not shrink goes uncompressed: the flag is per
		// frame, so a peer reads both kinds on one connection.
		if segmentsTotal(compressed) < total {
			segs, flags = compressed, FrameEarlyDataCompressed
		}
	}
	return segs, buildPreamble(&w.preamble, f.Tag, segs, f.Alignment, w.limit, flags)
}

// encode assembles the prepared frame in one piece.
func (w *Writer) encode(segs [][]byte) ([]byte, error) {
	if w.crypto != nil {
		return w.secureFrame(w.preamble[:], segs)
	}
	out := crcPrefix(w.assemble(crcFrameSize(segs))[:0], w.preamble[:], segs)
	if len(segs) > 1 {
		out = crcEpilogue(out, segs)
	}
	return out, nil
}

// crcFrameSize is the on-wire size of a CRC frame, with room for the first
// segment's checksum and the epilogue even when the frame omits them.
func crcFrameSize(segs [][]byte) int {
	return int(preambleSize + checksumSize + segmentsTotal(segs) + crcEpilogueSize)
}

func crcPrefix(out, preamble []byte, segs [][]byte) []byte {
	out = append(out, preamble...)
	if len(segs[0]) > 0 {
		out = append(out, segs[0]...)
		out = binary.LittleEndian.AppendUint32(out, wire.CRC(^uint32(0), segs[0]))
	}
	for _, seg := range segs[1:] {
		out = append(out, seg...)
	}
	return out
}

func crcEpilogue(out []byte, segs [][]byte) []byte {
	out = append(out, 0x0e)
	for i := 1; i < maxSegments; i++ {
		var crc uint32
		if i < len(segs) {
			crc = wire.CRC(^uint32(0), segs[i])
		}
		out = binary.LittleEndian.AppendUint32(out, crc)
	}
	return out
}

func (r *Reader) readBytes(n uint64) ([]byte, error) {
	// The codec allowance also covers secure frame padding and tags.
	if n > math.MaxInt || n > compressedLimit(r.limit) {
		return nil, wire.ErrLimit
	}
	p := make([]byte, int(n))
	_, err := io.ReadFull(r.input, p)
	return p, err
}

// Read returns the next frame with owned segments. Only ErrAborted permits another read after failure.
func (r *Reader) Read() (Frame, error) {
	if r.err != nil {
		return Frame{}, r.err
	}
	f, err := r.read()
	if err != nil && !errors.Is(err, ErrAborted) {
		r.err = err
	}
	return f, err
}

func (r *Reader) read() (Frame, error) {
	if r.crypto != nil {
		return r.readSecure()
	}
	p := r.scratch[:preambleSize]
	if _, err := io.ReadFull(r.input, p); err != nil {
		return Frame{}, err
	}
	f, sizes, flags, err := parsePreamble(p, r.limit)
	if err != nil {
		return Frame{}, err
	}
	n := len(f.Segments)
	for i, size := range sizes[:n] {
		f.Segments[i], err = r.readBytes(uint64(size))
		if err != nil {
			return Frame{}, err
		}
		if i == 0 && size > 0 {
			crc := r.scratch[:checksumSize]
			if _, err := io.ReadFull(r.input, crc); err != nil {
				return Frame{}, err
			}
			if wire.CRC(^uint32(0), f.Segments[i]) != binary.LittleEndian.Uint32(crc) {
				return Frame{}, ErrCRC
			}
		}
	}
	if n > 1 {
		epi := r.scratch[:crcEpilogueSize]
		if _, err := io.ReadFull(r.input, epi); err != nil {
			return Frame{}, err
		}
		for i := 1; i < n; i++ {
			want := wire.CRC(^uint32(0), f.Segments[i])
			if binary.LittleEndian.Uint32(epi[1+(i-1)*checksumSize:]) != want {
				return Frame{}, ErrCRC
			}
		}
		if err := checkStatus(epi[0]); err != nil {
			return Frame{}, err
		}
	}
	if err := r.decompressFrame(&f, flags); err != nil {
		return Frame{}, err
	}
	return f, nil
}

func checkStatus(status byte) error {
	switch status & 0x0f {
	case 0x0e:
		return nil
	case 0x01:
		return ErrAborted
	default:
		return fmt.Errorf("%w: late status %#x", message.ErrFrame, status)
	}
}
