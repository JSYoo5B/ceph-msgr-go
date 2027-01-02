package transport

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

const fuzzFrameLimit = 4096

// splitFuzzSegments turns fuzzer bytes into one to four segments: the first
// byte picks the count, the next count-1 bytes each pick a segment length (as
// far as input remains), and the rest is the last segment.
func splitFuzzSegments(p []byte) [][]byte {
	if len(p) == 0 {
		return [][]byte{nil}
	}
	n, p := 1+int(p[0])%4, p[1:]
	lengths := p[:min(n-1, len(p))]
	p = p[len(lengths):]
	segs := make([][]byte, 0, n)
	for _, length := range lengths {
		size := min(int(length), len(p))
		segs, p = append(segs, p[:size]), p[size:]
	}
	return append(segs, p)
}

// FuzzCompressedFrameReader frames fuzzer-chosen compressed segment bytes,
// declared-length prefixes included, in a CRC-valid frame flagged compressed,
// so hostile compressed input reaches the decoder instead of stopping at the
// preamble or segment CRC. The first byte picks the negotiated codec. A
// successful read never yields more decompressed bytes than the frame limit.
func FuzzCompressedFrameReader(f *testing.F) {
	for i, method := range SupportedCompressionMethods {
		a, err := compressSegment(method, bytes.Repeat([]byte("ab"), 300))
		if err != nil {
			f.Fatal(err)
		}
		b, err := compressSegment(method, []byte{1, 2, 3})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(append([]byte{byte(i), 1, byte(len(a))}, append(a, b...)...))
		f.Add(append([]byte{byte(i), 0}, a...))
	}
	zstdHuge, err := compressSegment(CompAlgZstd, []byte("short"))
	if err != nil {
		f.Fatal(err)
	}
	binary.LittleEndian.PutUint32(zstdHuge, 0xffffffff)
	f.Add(append([]byte{0, 0}, zstdHuge...))
	f.Add(append([]byte{1, 0}, append(binary.AppendUvarint(nil, 0xffffffff), 0, 'x')...))
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) == 0 {
			return
		}
		method := SupportedCompressionMethods[int(p[0])%len(SupportedCompressionMethods)]
		r := NewReader(bytes.NewReader(compressedCRCFrame(t, splitFuzzSegments(p[1:])...)), fuzzFrameLimit)
		if err := r.EnableCompression(method); err != nil {
			t.Fatal(err)
		}
		frame, err := r.Read()
		if err == nil && segmentsTotal(frame.Segments) > fuzzFrameLimit {
			t.Fatalf("decompressed %d bytes past the %d-byte limit", segmentsTotal(frame.Segments), fuzzFrameLimit)
		}
	})
}

// FuzzSecureFramePlaintext seals fuzzer-chosen plaintext with the reader's own
// key, so the secure reader's preamble, segment and epilogue parsing runs on
// authenticated input; FuzzSecureFrameReader feeds ciphertext that almost never
// authenticates. The input is the 80-byte first block, whose preamble CRC is
// recomputed so changed header fields reach the checks after it, followed by
// two more sealed chunks whose lengths the next two bytes choose (in 16-byte
// units).
func FuzzSecureFramePlaintext(f *testing.F) {
	for _, v := range fixtures(f) {
		key, nonce := testKeyNonce()
		r := NewReader(bytes.NewReader(decodeHex(f, v.Secure)), 0)
		if err := r.EnableSecure(key, nonce); err != nil {
			f.Fatal(err)
		}
		// Seed with the plaintext preamble of each independent vector.
		frame, err := r.Read()
		if err != nil {
			f.Fatal(err)
		}
		var p [32]byte
		err = buildPreamble(&p, frame.Tag, frame.Segments[:trailingSegments(frame.Segments)], frame.Alignment, 1<<20, 0)
		if err != nil {
			f.Fatal(err)
		}
		first := make([]byte, 80)
		copy(first, p[:])
		copy(first[32:], frame.Segments[0])
		f.Add(append(first, 0, 0))
	}
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) < 82 {
			return
		}
		key, nonce := testKeyNonce()
		var sealed bytes.Buffer
		w := NewWriter(&sealed, 0)
		if err := w.EnableSecure(key, nonce); err != nil {
			t.Fatal(err)
		}
		first := append([]byte(nil), p[:80]...)
		binary.LittleEndian.PutUint32(first[28:], wire.CRC(0, first[:28]))
		chunks := [][]byte{first}
		rest := p[82:]
		for _, units := range p[80:82] {
			n := min(int(units)*16, len(rest)&^15)
			if n == 0 {
				break
			}
			chunks, rest = append(chunks, rest[:n]), rest[n:]
		}
		for _, chunk := range chunks {
			out, err := w.crypto.seal(chunk)
			if err != nil {
				t.Fatal(err)
			}
			sealed.Write(out)
		}
		r := NewReader(&sealed, fuzzFrameLimit)
		if err := r.EnableSecure(key, nonce); err != nil {
			t.Fatal(err)
		}
		frame, err := r.Read()
		if err == nil && segmentsTotal(frame.Segments) > fuzzFrameLimit {
			t.Fatalf("returned %d bytes past the %d-byte limit", segmentsTotal(frame.Segments), fuzzFrameLimit)
		}
	})
}
