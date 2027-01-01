package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func (s *gcmState) seal(p []byte) ([]byte, error) {
	n, err := s.next()
	if err != nil {
		return nil, err
	}
	return s.aead.Seal(nil, n[:], p, nil), nil
}
func pad(p []byte) []byte { out := make([]byte, padded(uint64(len(p)))); copy(out, p); return out }

func TestSecureRecordStorage(t *testing.T) {
	for _, first := range []int{0, 47, 48, 49, 64, 65} {
		for _, last := range []int{1, 15, 16, 17, 31, 32, 33} {
			segs := [][]byte{bytes.Repeat([]byte{1}, first), {2}, nil, bytes.Repeat([]byte{3}, last)}
			original := bytes.Join(segs, nil)
			key, nonce := testKeyNonce()
			ref, err := newGCM(key, nonce)
			if err != nil {
				t.Fatal(err)
			}
			var pre [32]byte
			err = buildPreamble(&pre, Message, segs, nil, 1024, 0)
			if err != nil {
				t.Fatal(err)
			}
			head := make([]byte, 80)
			copy(head, pre[:])
			copy(head[32:], segs[0])
			var expected []byte
			add := func(record []byte) {
				part, err := ref.seal(record)
				if err != nil {
					t.Fatal(err)
				}
				expected = append(expected, part...)
			}
			add(head)
			if first > 48 {
				add(pad(segs[0][48:]))
			}
			tail := append(pad(segs[1]), pad(segs[3])...)
			add(append(tail, pad([]byte{14})...))
			var buf bytes.Buffer
			w := NewWriter(&buf, 0)
			if err := w.EnableSecure(key, nonce); err != nil {
				t.Fatal(err)
			}
			if err := w.Write(Frame{Tag: Message, Segments: segs}); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(buf.Bytes(), expected) || !bytes.Equal(bytes.Join(segs, nil), original) || w.crypto.nonce != ref.nonce {
				t.Fatalf("wire, input or nonce mismatch at %d/%d", first, last)
			}
			for _, bad := range []int{-1, 95, len(expected) - 1} {
				input := bytes.Clone(expected)
				if bad >= 0 {
					input[bad] ^= 1
				}
				r := NewReader(bytes.NewReader(input), 0)
				if err := r.EnableSecure(key, nonce); err != nil {
					t.Fatal(err)
				}
				f, err := r.Read()
				if bad >= 0 {
					if !errors.Is(err, ErrAuthentication) || f.Segments != nil {
						t.Fatalf("published corrupt frame: %v", err)
					}
					if _, again := r.Read(); again != err {
						t.Fatal("lost terminal error")
					}
					continue
				}
				if err != nil || !bytes.Equal(bytes.Join(f.Segments, nil), original) || r.crypto.nonce != ref.nonce {
					t.Fatalf("read mismatch: %v", err)
				}
				for _, s := range f.Segments[1:] {
					if cap(s) != len(s) {
						t.Fatal("tail segment exposes adjacent storage")
					}
				}
			}
		}
	}
}

type partialRecordWriter struct{ calls int }

func (p *partialRecordWriter) Write(b []byte) (int, error) {
	p.calls++
	return len(b) / 2, io.ErrClosedPipe
}

func TestSecureTerminalWrite(t *testing.T) {
	for _, want := range []error{ErrNonce, io.ErrClosedPipe} {
		key, nonce := testKeyNonce()
		if want == ErrNonce {
			binary.LittleEndian.PutUint64(nonce[4:], math.MaxUint64)
		}
		sink := new(partialRecordWriter)
		w := NewWriter(sink, 1)
		if err := w.EnableSecure(key, nonce); err != nil {
			t.Fatal(err)
		}
		f := Frame{Tag: Message, Segments: [][]byte{{1}, {2}}}
		if err := w.Write(f); !errors.Is(err, wire.ErrLimit) || !bytes.Equal(nonce, w.crypto.nonce[:]) {
			t.Fatal("limit consumed nonce", err)
		}
		w.SetLimit(2)
		for range 2 {
			if err := w.Write(f); !errors.Is(err, want) {
				t.Fatal(err)
			}
		}
		if want == ErrNonce && sink.calls != 0 || want == io.ErrClosedPipe && sink.calls != 1 {
			t.Fatal(sink.calls)
		}
	}
}
