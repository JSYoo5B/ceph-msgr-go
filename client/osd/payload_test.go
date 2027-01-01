package osd

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func payloadVector(t testing.TB, kind string, size int) (Request, message.Message) {
	t.Helper()
	in := osdValidationRequest()
	in.Operations = nil
	n := 1
	if kind == "compound" {
		n = 2
	}
	outputs := make([][]byte, n)
	results := make([]int32, n)
	for i := range n {
		op := Operation{Code: Read, Offset: uint64(i * size / n), Length: uint64(size / n)}
		data := bytes.Repeat([]byte{byte(i + 1)}, size/n)
		if kind == "write" {
			op.Code = Write
			op.Data = data
		} else {
			outputs[i] = data
			results[i] = int32(len(data))
		}
		in.Operations = append(in.Operations, op)
	}
	return in, syntheticOSDReply(t, in.Operations, outputs, results, 0, cephosd.FlagOnDisk)
}

// BenchmarkObjectPayload isolates the validated request, the message header
// and buffered handoff used by the reader, and completion. Dispatch excludes
// network, framing, pending-map lookup and scheduling. Immutable input frames
// stand in for fresh reader allocations. No result is modified between runs.
func BenchmarkObjectPayload(b *testing.B) {
	o := nativeReplyV8Connection(control.OSDProfileObjectHash)
	for _, size := range []int{4096, 4 << 20} {
		for _, kind := range []string{"read", "write", "compound"} {
			in, m := payloadVector(b, kind, size)
			input, err := o.requestInput(in)
			if err != nil {
				b.Fatal(err)
			}
			p, err := o.prepare(input, nil)
			if err != nil {
				b.Fatal(err)
			}
			encoded, err := p.Encode()
			if err != nil {
				b.Fatal(err)
			}
			name := fmt.Sprintf("%s/%d/", kind, size)
			b.Run(name+"prepare", func(b *testing.B) {
				for b.Loop() {
					req, err := o.requestInput(in)
					if err != nil {
						b.Fatal(err)
					}
					prepared, err := o.prepare(req, nil)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := prepared.Encode(); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(name+"dispatch", func(b *testing.B) {
				f := transport.MessageFrame(m)
				if kind == "write" {
					f = transport.MessageFrame(encoded)
				}
				ch := make(chan message.Message, 1)
				for b.Loop() {
					msg, err := transport.DecodeMessage(f)
					if err != nil {
						b.Fatal(err)
					}
					ch <- msg
					<-ch
				}
			})
			for label, owned := range map[string]bool{"copy": false, "take": true} {
				b.Run(name+"reply/"+label, func(b *testing.B) {
					for b.Loop() {
						decoded, err := o.decodeObjectReply(m, owned)
						if err != nil {
							b.Fatal(err)
						}
						if err := p.ValidateReply(decoded, false); err != nil {
							b.Fatal(err)
						}
						result := rawOSDReply(decoded)
						result.fillObjectOutputs(input.Operations, decoded)
					}
				})
			}
			if kind == "write" {
				b.Run(name+"rejected", func(b *testing.B) {
					in.Operations[0].Length++
					for b.Loop() {
						req, err := o.requestInput(in)
						if err != nil {
							b.Fatal(err)
						}
						if _, err := o.prepare(req, nil); err == nil {
							b.Fatal("accepted wrong write size")
						}
					}
				})
			}
		}
	}
}

func payloadLiveBytes() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// BenchmarkObjectReplyLive reports heap deltas with one incoming message
// and result both live, then just the first operation retained. Use -benchtime=1x
// in an otherwise idle process. GC noise makes these observations unsuitable
// as thresholds.
func BenchmarkObjectReplyLive(b *testing.B) {
	o := nativeReplyV8Connection(control.OSDProfileObjectHash)
	for label, owned := range map[string]bool{"copy": false, "take": true} {
		b.Run(label, func(b *testing.B) {
			for b.Loop() {
				start := payloadLiveBytes()
				_, m := payloadVector(b, "compound", 4<<20)
				m.Data = bytes.Clone(m.Data) // Model an exact-sized reader segment.
				r, err := o.decodeObjectReply(m, owned)
				if err != nil {
					b.Fatal(err)
				}
				result := publicOSDReply(r)
				both := payloadLiveBytes()
				runtime.KeepAlive(m)
				runtime.KeepAlive(result)
				view := result.Operations[0].Data[:1:1]
				first := payloadLiveBytes()
				runtime.KeepAlive(view)
				end := payloadLiveBytes()
				b.ReportMetric(float64(both-start), "handoff-B")
				b.ReportMetric(float64(first-start), "view-B")
				b.ReportMetric(float64(end-start), "released-B")
			}
		})
	}
}

// Native vectors own their input and can reuse it after decoding.
func (o *Connection) decodeReply(m message.Message) (osdproto.Reply, error) {
	return o.decodeObjectReply(m, false)
}

func TestObjectPayloadBoundaries(t *testing.T) {
	o := nativeReplyV8Connection(control.OSDProfileObjectHash)
	for _, size := range []int{2, 4096} {
		_, m := payloadVector(t, "compound", size)
		// Simulate the common allocation containing secure front, data and trailer.
		tail := make([]byte, len(m.Front)+size+16)
		start := copy(tail, m.Front)
		copy(tail[start:], m.Data)
		m.Front, m.Data = tail[:start], tail[start:start+size]
		borrowed, err := o.decodeReply(m)
		if err != nil {
			t.Fatal(err)
		}
		owned, err := o.decodeObjectReply(m, true)
		if err != nil {
			t.Fatal(err)
		}
		if &owned.RawFront[0] == &tail[0] || (&owned.RawData[0] == &tail[start]) != (size >= start) {
			t.Fatal("wrong segment retained", size)
		}
		if size >= start && cap(owned.RawData) != size {
			t.Fatal("data can reach the trailer")
		}
		r := publicOSDReply(owned)
		first := r.Operations[0].Data
		if cap(first) != len(first) {
			t.Fatal("operation can overwrite next output")
		}
		first[0] = 3
		if r.RawData[0] != 3 || borrowed.RawData[0] != 1 || r.Operations[1].Data[0] != 2 {
			t.Fatal("unexpected sharing across replies or operations")
		}
	}
}

func TestObjectPayloadSurvivesTrafficAndClose(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	run := func(kind string) Reply {
		in, m := payloadVector(t, kind, 4096)
		done := make(chan Reply, 1)
		go func() {
			result, err := o.Request(ctx, in)
			if err != nil {
				t.Error(err)
			}
			done <- result
		}()
		sent := peer.next(t)
		m.Transaction = sent.Transaction
		if err := peer.writeMessage(m); err != nil {
			t.Fatal(err)
		}
		result := <-done
		clear(in.Operations[0].Data)
		clear(in.Operations)
		return result
	}
	first := run("compound")
	front, data := bytes.Clone(first.RawFront), bytes.Clone(first.RawData)
	run("write")
	next := run("compound")
	clear(next.RawData)
	clear(next.RawFront)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.RawFront, front) || !bytes.Equal(first.RawData, data) || !bytes.Equal(first.Operations[1].Data, data[2048:]) {
		t.Fatal("saved reply changed")
	}
}
