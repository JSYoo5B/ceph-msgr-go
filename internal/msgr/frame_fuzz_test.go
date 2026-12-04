package msgr

import (
	"bytes"
	"testing"
)

const fuzzFrameLimit = 4096

// FuzzCompressedFrameReader reads arbitrary CRC-mode input with a negotiated
// codec, so decompression of hostile segments is exercised, which
// FuzzFrameReader never enables. The first byte picks the codec. A successful
// read never yields more decompressed bytes than the frame limit.
func FuzzCompressedFrameReader(f *testing.F) {
	for i, method := range SupportedCompressionMethods {
		var buf bytes.Buffer
		w := NewWriter(&buf, fuzzFrameLimit)
		if err := w.EnableCompression(method, 1); err != nil {
			f.Fatal(err)
		}
		if err := w.Write(Frame{Tag: Message, Segments: [][]byte{bytes.Repeat([]byte("ab"), 300), {1, 2, 3}}}); err != nil {
			f.Fatal(err)
		}
		f.Add(append([]byte{byte(i)}, buf.Bytes()...))
	}
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) == 0 {
			return
		}
		method := SupportedCompressionMethods[int(p[0])%len(SupportedCompressionMethods)]
		r := NewReader(bytes.NewReader(p[1:]), fuzzFrameLimit)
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
// authenticates. The input is the 80-byte first block followed by two more
// sealed chunks whose lengths the next two bytes choose (in 16-byte units).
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
		p, err := buildPreamble(frame.Tag, frame.Segments[:trailingSegments(frame.Segments)], frame.Alignment, 1<<20, 0)
		if err != nil {
			f.Fatal(err)
		}
		first := make([]byte, 80)
		copy(first, p)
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
		chunks := [][]byte{p[:80]}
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
