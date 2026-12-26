package transport

import (
	"bytes"
	"errors"
	"io"
	"math"
	"testing"
	"testing/iotest"
)

// callRecorder keeps the stream and the number of calls that built it.
type callRecorder struct {
	bytes.Buffer
	calls int
	fail  error
}

func (c *callRecorder) Write(p []byte) (int, error) {
	c.calls++
	if c.fail != nil {
		return len(p) / 2, c.fail
	}
	return c.Buffer.Write(p)
}

func joinFrames() []Frame {
	frame := func(fill byte, sizes ...int) Frame {
		f := Frame{Tag: Message}
		for _, n := range sizes {
			f.Segments = append(f.Segments, bytes.Repeat([]byte{fill}, n))
		}
		return f
	}
	return []Frame{
		frame(0xff, 41, 700, 0, 5000), {Tag: Ack, Segments: [][]byte{make([]byte, 8)}},
		frame(1, 48), frame(2, 49, 1, 1, 1), frame(3, 41, 0, 0, 4096), frame(4, 0), frame(5, 1, 0, 17),
	}
}

// joinPair returns a reader and writer over output in the named mode.
func joinPair(t *testing.T, mode string, input io.Reader, output io.Writer) (*Reader, *Writer) {
	t.Helper()
	r, w := NewReader(input, 0), NewWriter(output, 0)
	var err error
	switch mode {
	case "secure":
		key, nonce := testKeyNonce()
		err = errors.Join(r.EnableSecure(key, nonce), w.EnableSecure(key, nonce))
	case "compressed":
		err = errors.Join(r.EnableCompression(CompAlgZstd), w.EnableCompression(CompAlgZstd, 0))
	}
	if err != nil {
		t.Fatal(err)
	}
	return r, w
}

// TestHeldFramesMatchSeparateWrites compares the joined stream, built twice in
// reused storage, with the same frames written one by one.
func TestHeldFramesMatchSeparateWrites(t *testing.T) {
	for _, mode := range []string{"crc", "secure", "compressed"} {
		t.Run(mode, func(t *testing.T) {
			var joined, separate callRecorder
			_, w := joinPair(t, mode, nil, &joined)
			_, reference := joinPair(t, mode, nil, &separate)
			for range 2 {
				for _, f := range joinFrames() {
					if !w.CanHold(segmentsTotal(f.Segments)) {
						t.Fatal("small frame refused")
					}
					before := w.joined.size
					if err := errors.Join(w.Hold(f), reference.Write(f)); err != nil {
						t.Fatal(err)
					}
					if added := w.joined.size - before; added > int(segmentsTotal(f.Segments))+maxFrameOverhead {
						t.Fatalf("frame of %d bytes took %d", segmentsTotal(f.Segments), added)
					}
				}
				calls := joined.calls
				if err := w.Flush(); err != nil || joined.calls != calls+1 {
					t.Fatal("held frames took", joined.calls-calls, "writes", err)
				}
				if w.joined.storage != nil {
					t.Fatal("an idle writer retains joined storage")
				}
			}
			if !bytes.Equal(joined.Bytes(), separate.Bytes()) {
				t.Fatal("joined stream differs from separate writes")
			}
			// A plain write goes behind held frames.
			frames := joinFrames()
			if err := errors.Join(w.Hold(frames[1]), w.Write(frames[2]), reference.Write(frames[1]), reference.Write(frames[2])); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(joined.Bytes(), separate.Bytes()) {
				t.Fatal("a write overtook a held frame")
			}
		})
	}
}

// TestHoldUpToItsBound fills the storage with the largest frame admitted.
func TestHoldUpToItsBound(t *testing.T) {
	for _, mode := range []string{"crc", "secure"} {
		var out callRecorder
		r, w := joinPair(t, mode, &out, &out)
		// Four segments off the padding boundary need the most framing.
		size := maxJoined - maxFrameOverhead
		f := Frame{Tag: Message, Segments: [][]byte{make([]byte, 49), {1}, {2}, make([]byte, size-51)}}
		if !w.CanHold(uint64(size)) || w.CanHold(uint64(size)+1) || w.CanHold(math.MaxUint64) {
			t.Fatal(mode, "admission bound")
		}
		if err := errors.Join(w.Hold(f), w.Flush()); err != nil {
			t.Fatal(err)
		}
		if got, err := r.Read(); err != nil || len(got.Segments[3]) != size-51 {
			t.Fatal(mode, err)
		}
	}
}

func TestHoldFailuresKeepEarlierFrames(t *testing.T) {
	ack := Frame{Tag: Ack, Segments: [][]byte{make([]byte, 8)}}
	var out callRecorder
	r, w := joinPair(t, "secure", &out, &out)
	w.crypto.nonce, r.crypto.nonce = [12]byte{4: 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, [12]byte{4: 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	if err := w.Hold(ack); err != nil {
		t.Fatal(err)
	}
	if err := w.Hold(ack); !errors.Is(err, ErrNonce) {
		t.Fatal("exhausted nonce was reused", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if f, err := r.Read(); err != nil || f.Tag != Ack || out.Len() != 0 {
		t.Fatal("the frame before the failure was lost or followed by a partial one", err)
	}
	if err := w.Write(ack); !errors.Is(err, ErrNonce) {
		t.Fatal("the failure is not sticky", err)
	}

	// A partial joined write ends the stream and drops its storage.
	failed := errors.New("write failed")
	for _, end := range []func(*Writer) error{
		(*Writer).Flush,
		func(w *Writer) error { w.Abort(failed); return failed },
	} {
		out := callRecorder{fail: failed}
		_, w := joinPair(t, "crc", nil, &out)
		if err := w.Hold(ack); err != nil {
			t.Fatal(err)
		}
		if err := end(w); !errors.Is(err, failed) || w.joined.storage != nil {
			t.Fatal("failed write", err)
		}
		calls := out.calls
		if errors.Join(w.Hold(ack)) == nil || w.Write(ack) == nil || w.Flush() != nil || out.calls != calls {
			t.Fatal("a failed stream was used again")
		}
	}
}

// readCounter counts the reads that reach the stream.
type readCounter struct {
	io.Reader
	calls int
}

func (c *readCounter) Read(p []byte) (int, error) { c.calls++; return c.Reader.Read(p) }

// TestBufferedReader delivers a stream whole and in the smallest pieces. Bulk
// data bypasses the buffer, returned frames own their bytes and a stream that
// ends inside a frame is truncated, never cleanly closed.
func TestBufferedReader(t *testing.T) {
	for _, mode := range []string{"crc", "secure", "compressed"} {
		for name, pieces := range map[string]func(io.Reader) io.Reader{
			"whole": func(r io.Reader) io.Reader { return r }, "bytes": iotest.OneByteReader, "halves": iotest.HalfReader,
		} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				var stream bytes.Buffer
				frames := append(joinFrames(), Frame{Tag: Message, Segments: [][]byte{make([]byte, 41), nil, nil, bytes.Repeat([]byte{7}, 100<<10)}})
				frames = append(frames, joinFrames()...)
				_, w := joinPair(t, mode, nil, &stream)
				for _, f := range frames {
					if err := w.Write(f); err != nil {
						t.Fatal(err)
					}
				}
				wire := bytes.Clone(stream.Bytes())
				r, _ := joinPair(t, mode, pieces(&stream), io.Discard)
				r.Buffer()
				var got []Frame
				for range frames {
					f, err := r.Read()
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, f)
				}
				if _, err := r.Read(); err != io.EOF {
					t.Fatal("clean end", err)
				}
				for i, f := range frames {
					for j, segment := range f.Segments[:trailingSegments(f.Segments)] {
						if !bytes.Equal(got[i].Segments[j], segment) {
							t.Fatal("frame", i, "segment", j)
						}
					}
				}
				r, _ = joinPair(t, mode, pieces(bytes.NewReader(wire[:len(wire)-1])), io.Discard)
				r.Buffer()
				var err error
				for range frames {
					if _, err = r.Read(); err != nil {
						break
					}
				}
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatal("truncated frame", err)
				}
			})
		}
	}
	// One read takes a complete 4 KiB reply and the frames behind it.
	var stream bytes.Buffer
	_, w := joinPair(t, "crc", nil, &stream)
	for _, f := range joinFrames()[1:5] {
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	input := &readCounter{Reader: &stream}
	r := NewReader(input, 0)
	r.Buffer()
	for range 4 {
		if _, err := r.Read(); err != nil {
			t.Fatal(err)
		}
	}
	if input.calls != 1 {
		t.Fatal("small frames took", input.calls, "reads")
	}
}
