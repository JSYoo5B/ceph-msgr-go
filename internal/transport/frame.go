package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Tag is a msgr2.1 frame tag, as numbered by src/msg/async/frames_v2.h at
// Ceph v20.2.4 (commit 7f793731f1b39eb4f465e960113d2363c311b964); the
// handshake follows ProtocolV2.cc at the same tag. Each tag's comment states
// its phase, what the Go client does with it and what it refuses, and then
// what the MGR acceptor (messenger.Accept serving the MGR-protocol listener)
// does with it. The other daemon roles' acceptors use the same Accept, and
// the lossless daemon-role sessions (MON peers, OSD cluster peers, MDS peers
// and an accepting MDS's CLIENT sessions) send and answer the resume tags as
// their stock policy does; messenger/accept.go and messenger/lossless.go
// state those sessions' handling, which this list does not repeat. A tag received outside the phase that expects it is terminal and
// never ignored: an ErrFrame, except that any other tag where AUTH_SIGNATURE
// is expected fails authentication (ErrAuthentication).
type Tag uint8

const (
	// Hello (banner exchange) is sent first with the client's entity type and
	// target address; exactly one Hello is received, and its entity type
	// must equal the requested role. Wrong role, extra segments or trailing
	// bytes are refused.
	// The MGR acceptor sends its own Hello with the peer's socket address
	// and admits only the peer entity types it lists.
	Hello Tag = iota + 1
	// AuthRequest (authentication) is sent once with CephX method 2 and one
	// requested connection mode, CRC or secure, never both.
	// The MGR acceptor receives it and refuses another method or a peer
	// offering none of its modes with AuthBadMethod.
	AuthRequest
	// AuthBadMethod (authentication) is received as a typed authentication
	// error carrying the server method and int32 result code. It is always
	// terminal: no method downgrade or retry.
	// The MGR acceptor sends it with -EOPNOTSUPP or -EACCES, allowing CephX
	// and its one mode.
	AuthBadMethod
	// AuthReplyMore (authentication) is received and answered by the CephX
	// state machine. A malformed payload is a protocol failure; at most 8
	// rounds are accepted.
	// The MGR acceptor sends it once, with the CephX authorizer challenge.
	AuthReplyMore
	// AuthRequestMore (authentication) is sent in answer to AuthReplyMore.
	// The MGR acceptor receives exactly one, the challenge response.
	AuthRequestMore
	// AuthDone (authentication) is received with the global ID; the selected
	// mode must equal the requested one and secure mode needs its secret.
	// A mode mismatch, a missing secret or no AuthDone within 8 rounds is
	// refused.
	// The MGR acceptor sends it with the ticket's global ID, its mode and
	// the authorizer reply.
	AuthDone
	// AuthSignature (authentication) is sent and received in both modes: the
	// client signs its received transcript and verifies the peer's signature
	// over its sent transcript with the CephX session key before admission.
	// A mismatch, or another tag in its place, is an authentication failure.
	// The MGR acceptor signs and verifies in the accepting direction.
	AuthSignature
	// ClientIdent (identification) is sent with the role's supported and
	// required feature masks, session flags and cookie.
	// The MGR acceptor receives it and checks its addresses, target,
	// numeric ID and feature masks.
	ClientIdent
	// ServerIdent (identification) is received; the target address must be
	// among the server's addresses, the daemon ID must match where required,
	// and its features and flags must be acceptable. Otherwise the session
	// is refused.
	// The MGR acceptor sends it with its address vector, global ID, a
	// connection global sequence and its lossy-server masks and flags.
	ServerIdent
	// IdentMissingFeatures (identification) is received as ErrFeatures with
	// the peer's 64-bit missing mask in the error text (no structured
	// field). It is always terminal; nothing is silently downgraded.
	// The MGR acceptor sends it for a missing required feature.
	IdentMissingFeatures
	// SessionReconnect (resume) is sent by a CLIENT connection only for an
	// explicit stateful resume (fresh MDS or CephFS) with the next global and
	// connect sequences.
	// The MGR acceptor receives it and answers a full SessionReset: a
	// lossy server resumes nothing.
	SessionReconnect
	// SessionReset (resume) is received as the terminal ErrSessionReset of a
	// stateful session; a request whose transmission began keeps an unknown
	// outcome.
	// The MGR acceptor sends it, full, in answer to SessionReconnect.
	SessionReset
	// SessionRetry (resume) is received; the connect sequence is advanced and
	// the reconnect resent, at most 8 times. Sequence overflow or a
	// malformed body is refused.
	SessionRetry
	// SessionRetryGlobal (resume) is received; the global sequence is
	// advanced and the reconnect resent, at most 8 times. Sequence overflow
	// or a malformed body is refused.
	SessionRetryGlobal
	// SessionReconnectOK (resume) is received; the stream resumes and
	// unacknowledged messages above the peer's sequence are retransmitted.
	SessionReconnectOK
	// Wait (resume) is received and refused on a CLIENT connection, which
	// implements no wait or replace policy. A pinned MDS, whose CLIENT policy is a server policy,
	// never answers SESSION_RECONNECT with it, and answers CLIENT_IDENT with
	// it only while it is replacing an existing connection of the same
	// address, a timing race (TestCephMDSSessionRetryIntegration). The fresh
	// and resume refusals are checked against the WAIT frame native Ceph
	// v20.2.4 assembles (internal/cephx/testdata/mgr-acceptor-native-provenance.json).
	Wait
	// Message (established) is sent and received. Sequence, ACK sequence and
	// resumable Session gaps are validated, duplicates dropped and replies matched to
	// pending requests by type and transaction. A zero sequence, an ACK
	// beyond what was sent, a gap on a resumable Session or a wrong reply type is refused.
	// Link permits forward jumps across peer restarts and partial resets.
	Message
	// Keepalive (established) is sent periodically; a received Keepalive is
	// echoed as KeepaliveAck. A segment other than 8 bytes is refused.
	Keepalive
	// KeepaliveAck (established) is received and refreshes liveness; the
	// keepalive timeout is the only liveness policy. A segment other than 8
	// bytes is refused.
	KeepaliveAck
	// Ack (established) is sent for received messages and received for sent
	// ones, releasing acknowledged messages. A sequence beyond what was sent
	// or a wrong length is refused.
	Ack
	// CompressionRequest (post-auth) is sent only when the peer banner
	// supports compression; it offers snappy and zstd on CRC connections and
	// declines on secure ones.
	// The MGR acceptor receives it and always declines.
	CompressionRequest
	// CompressionDone (post-auth) is received; a selected method must have
	// been offered and implemented.
	// The MGR acceptor sends it declined.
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

type Frame struct {
	Tag       Tag
	Segments  [][]byte
	Alignment []uint16
}

type Reader struct {
	input  io.Reader
	limit  uint32
	crypto *gcmState
	comp   CompressionAlgorithm
	err    error
}
type Writer struct {
	output  io.Writer
	limit   uint32
	crypto  *gcmState
	comp    CompressionAlgorithm
	compMin int
	err     error
}

func NewReader(r io.Reader, limit uint32) *Reader {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	return &Reader{input: r, limit: limit}
}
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

// buildPreamble encodes the 32-byte preamble for the given onwire segments
// (already compressed when flags marks it). The caller has dropped trailing
// empty segments.
func buildPreamble(tag Tag, segs [][]byte, align []uint16, limit uint32, flags byte) ([]byte, error) {
	n := len(segs)
	if tag < Hello || tag > CompressionDone || n < 1 || n > 4 {
		return nil, message.ErrFrame
	}
	p := make([]byte, 32)
	p[0], p[1] = byte(tag), byte(n)
	var total uint64
	for i, seg := range segs {
		total += uint64(len(seg))
		if total > uint64(limit) {
			return nil, wire.ErrLimit
		}
		binary.LittleEndian.PutUint32(p[2+i*6:], uint32(len(seg)))
		alignment := uint16(8)
		if i < len(align) {
			alignment = align[i]
		}
		binary.LittleEndian.PutUint16(p[6+i*6:], alignment)
	}
	p[26] = flags
	binary.LittleEndian.PutUint32(p[28:], wire.CRC(0, p[:28]))
	return p, nil
}

func parsePreamble(p []byte, limit uint32) (Frame, []uint32, byte, error) {
	var f Frame
	if len(p) != 32 {
		return f, nil, 0, message.ErrFrame
	}
	if wire.CRC(0, p[:28]) != binary.LittleEndian.Uint32(p[28:]) {
		return f, nil, 0, ErrCRC
	}
	n := int(p[1])
	f.Tag = Tag(p[0])
	flags := p[26]
	if n < 1 || n > 4 || f.Tag < Hello || f.Tag > CompressionDone || p[27] != 0 || flags&^FrameEarlyDataCompressed != 0 {
		return f, nil, 0, message.ErrFrame
	}
	sizes := make([]uint32, n)
	f.Alignment = make([]uint16, n)
	var total uint64
	for i := 0; i < 4; i++ {
		size := binary.LittleEndian.Uint32(p[2+i*6:])
		align := binary.LittleEndian.Uint16(p[6+i*6:])
		if i >= n {
			if size != 0 || align != 0 {
				return f, nil, 0, message.ErrFrame
			}
			continue
		}
		sizes[i], f.Alignment[i] = size, align
		total += uint64(size)
	}
	if total > uint64(limit) {
		return f, nil, 0, wire.ErrLimit
	}
	if n > 1 && sizes[n-1] == 0 {
		return f, nil, 0, message.ErrFrame
	}
	f.Segments = make([][]byte, n)
	return f, sizes, flags, nil
}

func (w *Writer) Write(f Frame) error {
	if w.err != nil {
		return w.err
	}
	if f.Tag < Hello || f.Tag > CompressionDone || len(f.Segments) < 1 || len(f.Segments) > 4 {
		return message.ErrFrame
	}
	n := trailingSegments(f.Segments)
	segs := f.Segments[:n]
	var flags byte
	// Compression runs before CRC and encryption (Ceph asm_compress). It is
	// only enabled on CRC-mode connections for now, so w.crypto is nil here.
	if w.comp != CompAlgNone && w.crypto == nil && segmentsTotal(segs) >= w.compMin {
		compressed, err := compressSegments(w.comp, segs)
		if err != nil {
			return err
		}
		segs, flags = compressed, FrameEarlyDataCompressed
	}
	p, err := buildPreamble(f.Tag, segs, f.Alignment, w.limit, flags)
	if err != nil {
		return err
	} // Nothing has been transmitted or sealed.
	var out []byte
	if w.crypto != nil {
		out, err = w.secureFrame(p, segs)
	} else {
		out = p
		if len(segs[0]) > 0 {
			out = append(out, segs[0]...)
			out = binary.LittleEndian.AppendUint32(out, wire.CRC(^uint32(0), segs[0]))
		}
		if n > 1 {
			for _, seg := range segs[1:] {
				out = append(out, seg...)
			}
			out = append(out, 0x0e)
			for i := 1; i < 4; i++ {
				var crc uint32
				if i < n {
					crc = wire.CRC(^uint32(0), segs[i])
				}
				out = binary.LittleEndian.AppendUint32(out, crc)
			}
		}
	}
	if err == nil {
		err = WriteFull(w.output, out)
	}
	if err != nil {
		w.err = err
	} // Nonces/partial writes cannot be rolled back.
	return err
}

func (r *Reader) readBytes(n uint64) ([]byte, error) {
	// Padding, tags and epilogues need only a small overhead beyond logical size.
	if n > uint64(r.limit)+128 {
		return nil, wire.ErrLimit
	}
	p := make([]byte, int(n))
	_, err := io.ReadFull(r.input, p)
	return p, err
}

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
	p, err := r.readBytes(32)
	if err != nil {
		return Frame{}, err
	}
	f, sizes, flags, err := parsePreamble(p, r.limit)
	if err != nil {
		return Frame{}, err
	}
	for i, size := range sizes {
		f.Segments[i], err = r.readBytes(uint64(size))
		if err != nil {
			return Frame{}, err
		}
		if i == 0 && size > 0 {
			crc, err := r.readBytes(4)
			if err != nil {
				return Frame{}, err
			}
			if wire.CRC(^uint32(0), f.Segments[i]) != binary.LittleEndian.Uint32(crc) {
				return Frame{}, ErrCRC
			}
		}
	}
	if len(sizes) > 1 {
		epi, err := r.readBytes(13)
		if err != nil {
			return Frame{}, err
		}
		for i := 1; i < len(sizes); i++ {
			want := wire.CRC(^uint32(0), f.Segments[i])
			if binary.LittleEndian.Uint32(epi[1+(i-1)*4:]) != want {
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
