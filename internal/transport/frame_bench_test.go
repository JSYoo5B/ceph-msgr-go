package transport

import (
	"bytes"
	"crypto/rand"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// BenchmarkMessageFrame measures uncompressed framing only. Use a fixed
// iteration count (for example -benchtime=64x) to bound the input work.
func BenchmarkMessageFrame(b *testing.B) {
	for _, size := range []struct {
		name string
		data int
	}{{"small", 0}, {"4MiB", 4 << 20}} {
		m := message.Message{Sequence: 1, Front: make([]byte, 117), Data: make([]byte, size.data)}
		f := Frame{Tag: Message, Segments: m.Segments()}
		for _, mode := range []string{"crc", "secure"} {
			name := size.name + "/" + mode
			b.Run(name+"/write", func(b *testing.B) {
				w := NewWriter(io.Discard, 0)
				if mode == "secure" {
					enableFrameCrypto(b, w, nil)
				}
				b.SetBytes(int64(m.FrameSize() - message.HeaderSize))
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if err := w.Write(f); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(name+"/read", func(b *testing.B) {
				b.SetBytes(int64(m.FrameSize() - message.HeaderSize))
				benchmarkFrameRead(b, f, mode == "secure")
			})
		}
	}
}

func enableFrameCrypto(b *testing.B, w *Writer, r *Reader) {
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		b.Fatal(err)
	}
	nonce := make([]byte, 12)
	if err := w.EnableSecure(key, nonce); err != nil {
		b.Fatal(err)
	}
	if r != nil {
		if err := r.EnableSecure(key, nonce); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkFrameRead(b *testing.B, f Frame, secure bool) {
	// Keep one writer and reader advancing in lockstep. Refill the same
	// buffer outside the timer instead of replaying a nonce or storing N frames.
	var stream bytes.Buffer
	w := NewWriter(&stream, 0)
	r := NewReader(&stream, 0)
	if secure {
		enableFrameCrypto(b, w, r)
	}
	batch := 256
	if len(f.Segments[3]) > 0 {
		batch = 2
	}
	b.ReportAllocs()
	b.ResetTimer()
	for remaining := b.N; remaining > 0; {
		b.StopTimer()
		n := min(batch, remaining)
		stream.Reset()
		for range n {
			if err := w.Write(f); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		for range n {
			if _, err := r.Read(); err != nil {
				b.Fatal(err)
			}
		}
		remaining -= n
	}
}

func BenchmarkJoinedWrites(b *testing.B) {
	w := NewWriter(io.Discard, 0)
	m := message.Message{Front: make([]byte, 117)}
	frame := MessageFrame(m)
	const batch = 16
	b.ReportAllocs()
	b.SetBytes(batch * int64(m.FrameSize()))
	for b.Loop() {
		for range batch {
			if !w.CanHold(m.FrameSize()) {
				b.Fatal("batch no longer fits")
			}
			if err := w.Hold(frame); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}
