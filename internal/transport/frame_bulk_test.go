package transport

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type bulkSink struct {
	buf                bytes.Buffer
	calls, fail, chunk int
}

func (s *bulkSink) Write(p []byte) (int, error) {
	s.calls++
	if s.calls == s.fail {
		return 1, io.ErrClosedPipe
	}
	if s.chunk > 0 {
		p = p[:min(len(p), s.chunk)]
	}
	return s.buf.Write(p)
}

func TestBulkCRCWrite(t *testing.T) {
	for _, size := range []int{256<<10 - 1, 256 << 10, 4 << 20} {
		data := bytes.Repeat([]byte{42}, size)
		f := Frame{Tag: Message, Segments: [][]byte{{1, 2}, {3}, nil, data}}
		sink := new(bulkSink)
		if err := NewWriter(sink, 0).Write(f); err != nil {
			t.Fatal(err)
		}
		want := 1
		if size >= 256<<10 {
			want = 3
		}
		if sink.calls != want {
			t.Fatalf("%d bytes: %d writes", size, sink.calls)
		}
		short := &bulkSink{chunk: 257}
		if err := NewWriter(short, 0).Write(f); err != nil || !bytes.Equal(short.buf.Bytes(), sink.buf.Bytes()) {
			t.Fatal("partial write", err)
		}
		if !bytes.Equal(data, bytes.Repeat([]byte{42}, size)) {
			t.Fatal("input changed")
		}
		clear(data)
		got, err := NewReader(&sink.buf, 0).Read()
		if err != nil || len(got.Segments) != 4 || !bytes.Equal(got.Segments[3], bytes.Repeat([]byte{42}, size)) {
			t.Fatal("payload or checksum", err)
		}
		for fail := 1; fail <= want; fail++ {
			broken := &bulkSink{fail: fail}
			w := NewWriter(broken, 0)
			for range 2 {
				if err := w.Write(f); !errors.Is(err, io.ErrClosedPipe) {
					t.Fatal(err)
				}
			}
			if broken.calls != fail {
				t.Fatal("continued after stream error")
			}
		}
	}
}
