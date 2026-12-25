package transport

import (
	"bytes"
	"testing"
)

// TestWriterScratchReuse interleaves large and small frames. Stale storage
// must not reach the wire, not even as secure padding, and must stay bounded.
func TestWriterScratchReuse(t *testing.T) {
	frame := func(fill byte, first, last int) Frame {
		return Frame{Tag: Message, Segments: [][]byte{bytes.Repeat([]byte{fill}, first), {fill}, nil, bytes.Repeat([]byte{fill}, last)}}
	}
	frames := []Frame{
		frame(0xff, 41, 700), frame(1, 41, 3), {Tag: Ack, Segments: [][]byte{make([]byte, 8)}},
		frame(0xee, 65, 5000), frame(2, 1, 1), frame(0xdd, 41, 300<<10), frame(3, 49, 17),
	}
	for _, secure := range []bool{false, true} {
		var got, want bytes.Buffer
		reused := NewWriter(&got, 0)
		key, nonce := testKeyNonce()
		if secure {
			if err := reused.EnableSecure(key, nonce); err != nil {
				t.Fatal(err)
			}
		}
		for i, f := range frames {
			got.Reset()
			want.Reset()
			// A writer without prior frames supplies the reference bytes.
			fresh := NewWriter(&want, 0)
			if secure {
				if err := fresh.EnableSecure(key, reused.crypto.nonce[:]); err != nil {
					t.Fatal(err)
				}
			}
			if err := fresh.Write(f); err != nil {
				t.Fatal(err)
			}
			if err := reused.Write(f); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), want.Bytes()) {
				t.Fatalf("secure=%v: frame %d depends on earlier frames", secure, i)
			}
			if cap(reused.scratch) > maxFrameScratch {
				t.Fatalf("retained %d bytes", cap(reused.scratch))
			}
		}
	}
}

// TestReaderScratchOwnership keeps one frame across later reads.
func TestReaderScratchOwnership(t *testing.T) {
	for _, secure := range []bool{false, true} {
		var stream bytes.Buffer
		w, r := NewWriter(&stream, 0), NewReader(&stream, 0)
		if secure {
			key, nonce := testKeyNonce()
			if err := w.EnableSecure(key, nonce); err != nil {
				t.Fatal(err)
			}
			if err := r.EnableSecure(key, nonce); err != nil {
				t.Fatal(err)
			}
		}
		var kept []Frame
		for i := range byte(4) {
			f := Frame{Tag: Message, Segments: [][]byte{bytes.Repeat([]byte{i + 1}, 60), {i + 1, i + 1}}, Alignment: []uint16{8, uint16(i)}}
			if err := w.Write(f); err != nil {
				t.Fatal(err)
			}
			read, err := r.Read()
			if err != nil {
				t.Fatal(err)
			}
			kept = append(kept, read)
		}
		for i, f := range kept {
			if f.Alignment[1] != uint16(i) || !bytes.Equal(f.Segments[0], bytes.Repeat([]byte{byte(i + 1)}, 60)) || !bytes.Equal(f.Segments[1], []byte{byte(i + 1), byte(i + 1)}) {
				t.Fatalf("secure=%v: frame %d changed after later reads", secure, i)
			}
		}
	}
}
