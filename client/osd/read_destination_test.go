package osd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// readInto models a synchronous alternative to Connection.Request. Destinations
// must be disjoint, writable, and exclusive until return. Use their lengths,
// never spare capacity. A short read fills only the returned prefix. On any
// request error preserve available raw output in Reply and leave dst alone.
// Access to dst stays on the waiting goroutine, after authenticated delivery
// and whole-vector validation. No writer, reader or late reply ever sees dst.
//
// Keep this out of the public API. Retaining independent raw output requires
// the same copy a consumer can already make. Even dropping raw access would
// leave an authenticated frame to scatter after verification. Borrowing write
// inputs instead would require delaying cancellation or exposing a separate
// release signal for a writer that can outlive the wait. Neither is needed
// for owned results or caller-directed resubmission.
//
// The candidate method would be ReadInto(ctx context.Context, in Request,
// dst [][]byte) (Reply, error). From admission through return, callers must
// keep inputs unchanged and leave destinations untouched. Reuse either on
// return, even if cancellation or close ended the wait and a late reply is
// still possible. An explicit retry supplies fresh inputs and destinations.
// A borrowed Write(ctx context.Context, in Request) (Reply, <-chan struct{},
// error) could release inputs by closing the channel after the final writer
// reference disappears. That would impose new coordination even on failure
// and could keep an arbitrarily large caller allocation alive for one slice.
// Existing synchronous callers can keep using Request and normal Go lifetimes.
func readInto(ctx context.Context, request func(context.Context, Request) (Reply, error), in Request, dst [][]byte) (Reply, error) {
	if len(dst) != len(in.Operations) {
		return Reply{}, io.ErrShortBuffer
	}
	for i, op := range in.Operations {
		if op.Code != Read {
			return Reply{}, errors.New("expected read")
		}
		if op.Length > uint64(len(dst[i])) {
			return Reply{}, io.ErrShortBuffer
		}
	}
	r, err := request(ctx, in)
	if err == nil {
		for i, op := range r.Operations {
			if op.Result >= 0 {
				copy(dst[i], op.Data)
			}
		}
	}
	return r, err
}

func TestReadIntoCompletion(t *testing.T) {
	in, _ := payloadVector(t, "compound", 8)
	dst := [][]byte{[]byte("....."), []byte(".....")}
	short := [][]byte{dst[0], dst[1][:3]}
	if _, err := readInto(t.Context(), nil, in, short); !errors.Is(err, io.ErrShortBuffer) {
		t.Fatal(err)
	}
	o := nativeReplyV8Connection(control.OSDProfileObjectHash)
	req, err := o.requestInput(in)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := o.prepare(req, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Authentication and close failures yield no reply at this boundary.
	authErr := errors.New("authentication failed")
	for _, cause := range []error{&Error{Code: -5}, authErr, messenger.ErrClosed, nil} {
		request := func(context.Context, Request) (Reply, error) {
			if cause == authErr || cause == messenger.ErrClosed {
				return Reply{}, cause
			}
			var m message.Message
			if cause != nil {
				m = osdXattrSyntheticReply(t, in.Operations, [][]byte{{1, 1}, nil}, []int32{2, -5}, -5, 0)
			} else {
				m = osdXattrSyntheticReply(t, in.Operations, [][]byte{{1, 1}, {2, 2, 2, 2}}, []int32{2, 4}, 0, 0)
			}
			decoded, err := o.decodeObjectReply(m, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := prepared.ValidateReply(decoded, false); err != nil {
				t.Fatal(err)
			}
			return publicOSDReply(decoded), cause
		}
		got, err := readInto(t.Context(), request, in, dst)
		if err != cause {
			t.Fatal(err)
		}
		if cause != nil {
			if string(dst[0]) != "....." || string(dst[1]) != "....." {
				t.Fatal("modified destination on error")
			}
			var server *Error
			if errors.As(err, &server) && !bytes.Equal(got.RawData, []byte{1, 1}) {
				t.Fatal("lost partial output")
			}
			continue
		}
		if !bytes.Equal(dst[0], []byte{1, 1, '.', '.', '.'}) || !bytes.Equal(dst[1], []byte{2, 2, 2, 2, '.'}) {
			t.Fatal(dst)
		}
		clear(dst[0])
		if got.RawData[0] != 1 {
			t.Fatal("destination aliases raw data")
		}
	}
}

func TestReadIntoReuseAfterSentCancellation(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	for _, kind := range []string{"read", "compound"} {
		in, m := payloadVector(t, kind, 4096)
		dst := make([][]byte, len(in.Operations))
		for i, op := range in.Operations {
			dst[i] = make([]byte, op.Length)
		}
		call, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { _, err := readInto(call, o.Request, in, dst); done <- err }()
		sent := peer.next(t)
		stop()
		var uncertain *messenger.OutcomeUnknownError
		if err := <-done; !errors.Is(err, context.Canceled) || !errors.As(err, &uncertain) {
			t.Fatal(err)
		}
		reused := make(chan struct{})
		go func() {
			defer close(reused)
			for _, d := range dst {
				for i := range d {
					d[i] = 9
				}
			}
		}()
		m.Transaction = sent.Transaction
		if err := osdMapsWrite(peer, m); err != nil {
			t.Fatal(err)
		}
		<-reused
		// A later completion on the same session orders processing of the late reply.
		go func() { _, err := o.Request(ctx, in); done <- err }()
		m.Transaction = peer.next(t).Transaction
		if err := osdMapsWrite(peer, m); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		for _, d := range dst {
			if !bytes.Equal(d, bytes.Repeat([]byte{9}, len(d))) {
				t.Fatal("late reply wrote through reused destination")
			}
		}
	}
}

// BenchmarkReadDestination compares delivery after the common decode. All
// destinations are reused. Live payload counts distinct backing bytes while
// both reply and destination remain available, excluding headers and padding.
func BenchmarkReadDestination(b *testing.B) {
	o := nativeReplyV8Connection(control.OSDProfileObjectHash)
	for _, size := range []int{4096, 4 << 20} {
		for _, kind := range []string{"read", "compound"} {
			in, m := payloadVector(b, kind, size)
			m.Data = bytes.Clone(m.Data)
			decoded, err := o.decodeObjectReply(m, true)
			if err != nil {
				b.Fatal(err)
			}
			r := publicOSDReply(decoded)
			request := func(context.Context, Request) (Reply, error) { return r, nil }
			for _, mode := range []string{"owned", "consumer-copy", "read-into"} {
				b.Run(fmt.Sprintf("%s/%d/%s", kind, size, mode), func(b *testing.B) {
					var dst [][]byte
					if mode != "owned" {
						for _, op := range in.Operations {
							dst = append(dst, make([]byte, op.Length))
						}
					}
					ctx := b.Context()
					for b.Loop() {
						if mode == "read-into" {
							if _, err := readInto(ctx, request, in, dst); err != nil {
								b.Fatal(err)
							}
						} else {
							reply, err := request(ctx, in)
							if err != nil {
								b.Fatal(err)
							}
							for i, d := range dst {
								copy(d, reply.Operations[i].Data)
							}
							runtime.KeepAlive(reply)
						}
					}
					copied := 0
					for i, d := range dst {
						if !bytes.Equal(d, r.Operations[i].Data) {
							b.Fatal("destination did not receive the read")
						}
						copied += len(d)
					}
					b.ReportMetric(float64(copied), "copy-B/op")
					b.ReportMetric(float64(len(r.RawData)+copied), "live-payload-B")
				})
			}
		}
	}
}

// Hold the next session write after the writer commits but before framing
// reads the payload. Returning from the local wait cannot release borrowed
// inputs at this point.
type payloadWriterGate struct {
	net.Conn
	armed            atomic.Bool
	entered, release chan struct{}
	ctx              context.Context
}

func (g *payloadWriterGate) SetWriteDeadline(deadline time.Time) error {
	if g.armed.CompareAndSwap(true, false) {
		close(g.entered)
		select {
		case <-g.release:
		case <-g.ctx.Done():
			return g.ctx.Err()
		}
	}
	return g.Conn.SetWriteDeadline(deadline)
}

func TestWriteInputReuseBeforeFraming(t *testing.T) {
	opts := controltest.Options(t, 20, [16]byte{1})
	opts.EnableOSD = true
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	gate := &payloadWriterGate{ctx: ctx, entered: make(chan struct{}), release: make(chan struct{})}
	peer := &osdTestPeer{done: make(chan struct{}), requests: make(chan message.Message, 1)}
	opts.DialContext = func(_ context.Context, _, endpoint string) (net.Conn, error) {
		client, server := net.Pipe()
		if endpoint != "192.0.2.1:6804" {
			clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: 20, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeOSD})
			return client, nil
		}
		gate.Conn, peer.conn = client, server
		peertest.Run(t, server, peer.serve)
		return gate, nil
	}
	c, err := control.Dial(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	in, _ := payloadVector(t, "write", 4096)
	original := bytes.Clone(in.Operations[0].Data)
	call, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	gate.armed.Store(true)
	go func() { _, err := o.Request(call, in); done <- err }()
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	var uncertain *messenger.OutcomeUnknownError
	if err := <-done; !errors.As(err, &uncertain) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	clear(in.Operations[0].Data)
	close(gate.release)
	if !bytes.Equal(peer.next(t).Data, original) {
		t.Fatal("writer accessed reused input")
	}
}
