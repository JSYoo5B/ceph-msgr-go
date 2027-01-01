package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// validCRCFrame returns a two-segment rev1 CRC frame and the offsets of its
// preamble fields, for tests that corrupt one field and re-sign the preamble.
func validCRCFrame(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := NewWriter(&buf, 0).Write(Frame{Tag: Message, Segments: [][]byte{{1, 2, 3}, {4, 5}}}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func resign(p []byte) { binary.LittleEndian.PutUint32(p[28:], wire.CRC(0, p[:28])) }

// Every preamble field the pinned decoder or this reader constrains is
// refused with ErrFrame after a valid preamble CRC, before any segment byte
// is consumed. Tentacle's FrameAssembler::fill_preamble zero-initialises the
// block (ceph/ceph/blob/v20.2.4/src/msg/async/frames_v2.cc), so the reserved
// byte, unknown flag bits and unused segment slots are zero in every native
// frame; refusing other values cannot reject a frame Ceph sends. Tags outside
// HELLO..COMPRESSION_DONE reach Ceph's unexpected-tag fault.
func TestMalformedPreambleFieldsAreRefusedBeforePayload(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(p []byte)
	}{
		{"tag zero", func(p []byte) { p[0] = 0 }},
		{"tag after COMPRESSION_DONE", func(p []byte) { p[0] = byte(CompressionDone) + 1 }},
		{"zero segments", func(p []byte) { p[1] = 0 }},
		{"five segments", func(p []byte) { p[1] = 5 }},
		{"reserved byte", func(p []byte) { p[27] = 1 }},
		{"unknown flag bit", func(p []byte) { p[26] = 0x02 }},
		{"unused slot length", func(p []byte) { binary.LittleEndian.PutUint32(p[2+2*6:], 1) }},
		{"unused slot alignment", func(p []byte) { binary.LittleEndian.PutUint16(p[6+3*6:], 8) }},
		{"empty last segment", func(p []byte) { binary.LittleEndian.PutUint32(p[2+1*6:], 0) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := validCRCFrame(t)
			tc.mutate(p)
			resign(p)
			input := bytes.NewReader(p)
			r := NewReader(input, 0)
			if _, err := r.Read(); !errors.Is(err, message.ErrFrame) {
				t.Fatalf("got %v, want ErrFrame", err)
			}
			if input.Len() != len(p)-32 {
				t.Fatalf("consumed %d payload bytes after a refused preamble", len(p)-32-input.Len())
			}
			if _, err := r.Read(); !errors.Is(err, message.ErrFrame) {
				t.Fatalf("a refused preamble did not poison the reader: %v", err)
			}
		})
	}
}

// A late status that is neither COMPLETE (0x0e) nor ABORTED (0x01) in its low
// nibble is a framing error, as in check_epilogue_late_status; the reserved
// high nibble is ignored.
func TestCRCLateStatusOutsideCompleteAndAbortedIsMalformed(t *testing.T) {
	for _, status := range []byte{0x00, 0x05, 0x0f} {
		f := crcLateStatusFrame(2, status)
		r := NewReader(bytes.NewReader(f.data), 0)
		if _, err := r.Read(); !errors.Is(err, message.ErrFrame) || errors.Is(err, ErrAborted) {
			t.Fatalf("late status %#x: got %v, want ErrFrame", status, err)
		}
	}
	for _, status := range []byte{0x1e, 0xee} {
		f := crcLateStatusFrame(2, status)
		if _, err := NewReader(bytes.NewReader(f.data), 0).Read(); err != nil {
			t.Fatalf("late status %#x with reserved bits: %v", status, err)
		}
	}
}

// A stream that ends inside the preamble, a segment, the first segment's CRC
// or the epilogue fails with an EOF error, never a partial frame.
func TestTruncatedCRCFrameFailsWithoutPartialFrame(t *testing.T) {
	p := validCRCFrame(t)
	for cut := 0; cut < len(p); cut++ {
		f, err := NewReader(bytes.NewReader(p[:cut]), 0).Read()
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("cut at %d of %d: got %v, want EOF", cut, len(p), err)
		}
		if f.Segments != nil {
			t.Fatalf("cut at %d returned segments", cut)
		}
	}
}

// A secure frame whose authenticated epilogue carries ABORTED is reported as
// ErrAborted without poisoning the stream; the next frame still decrypts,
// because the aborted frame consumed its nonces like any other.
func TestAbortedSecureFramePreservesStream(t *testing.T) {
	key, nonce := testKeyNonce()
	var buf bytes.Buffer
	w := NewWriter(&buf, 0)
	if err := w.EnableSecure(key, nonce); err != nil {
		t.Fatal(err)
	}
	segs := [][]byte{{1, 2, 3}, {4, 5}}
	var p [32]byte
	err := buildPreamble(&p, Message, segs, nil, 1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, 80)
	copy(first, p[:])
	copy(first[32:], segs[0])
	sealed, err := w.crypto.seal(first)
	if err != nil {
		t.Fatal(err)
	}
	tail := append(pad(segs[1]), 0x01)
	tail = append(tail, make([]byte, 15)...)
	part, err := w.crypto.seal(tail)
	if err != nil {
		t.Fatal(err)
	}
	buf.Write(append(sealed, part...))
	if err := w.Write(Frame{Tag: Ack, Segments: [][]byte{make([]byte, 8)}}); err != nil {
		t.Fatal(err)
	}

	r := NewReader(&buf, 0)
	if err := r.EnableSecure(key, nonce); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Read(); !errors.Is(err, ErrAborted) {
		t.Fatalf("aborted secure frame: %v", err)
	}
	if f, err := r.Read(); err != nil || f.Tag != Ack {
		t.Fatalf("stream lost after a secure abort: %v %v", f.Tag, err)
	}
}

// Refuse other prefixes and out-of-range lengths before reading the payload.
func TestBannerRefusesMsgr1AndMalformedBanners(t *testing.T) {
	local := Banner{Supported: Revision1 | Compression, Required: Revision1}
	good := Banner{Supported: Revision1, Required: Revision1}.Encode()
	withLength := func(n uint16) []byte {
		p := append([]byte(nil), good...)
		binary.LittleEndian.PutUint16(p[8:], n)
		return p
	}
	for _, tc := range []struct {
		name string
		in   []byte
	}{
		{"msgr1", []byte("ceph v027\n\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00")},
		{"other prefix", append([]byte("ceph v3\n"), good[8:]...)},
		{"short payload length", withLength(15)},
		{"long payload length", withLength(4097)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadBanner(bytes.NewReader(tc.in), local)
			if err == nil || errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("got %v, want a banner refusal", err)
			}
		})
	}
	for cut := 0; cut < len(good); cut++ {
		if _, err := ReadBanner(bytes.NewReader(good[:cut]), local); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("banner cut at %d: %v", cut, err)
		}
	}
	// A peer without REVISION_1 is msgr2.0 and is refused by feature check.
	if _, err := ReadBanner(bytes.NewReader(Banner{Supported: Compression}.Encode()), local); !errors.Is(err, ceph.ErrFeatures) {
		t.Fatalf("msgr2.0 peer: %v", err)
	}
}

func TestExtendedBannerTranscript(t *testing.T) {
	local := Banner{Supported: Revision1 | Compression, Required: Revision1}
	for _, n := range []uint16{16, 17, 4096} {
		p := append(local.Encode(), make([]byte, n-16)...)
		binary.LittleEndian.PutUint16(p[len(BannerPrefix):], n)
		var transcript bytes.Buffer
		input := bytes.NewReader(append(bytes.Clone(p), 0xaa))
		got, err := ReadBanner(io.TeeReader(input, &transcript), local)
		if err != nil || got != local || !bytes.Equal(p, transcript.Bytes()) || input.Len() != 1 {
			t.Fatalf("length %d: banner %v, recorded %d, remaining %d, err %v", n, got, transcript.Len(), input.Len(), err)
		}
		if _, err := ReadBanner(bytes.NewReader(p[:len(p)-1]), local); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("length %d truncated: %v", n, err)
		}
	}
}
