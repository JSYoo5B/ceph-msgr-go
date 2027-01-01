package osd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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

func TestReadReplyOwnershipAfterLateCompletion(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	for _, kind := range []string{"read", "compound"} {
		t.Run(kind, func(t *testing.T) {
			in, reply := payloadVector(t, kind, 4096)
			request := func(call context.Context) <-chan clienttest.Result[Reply] {
				return clienttest.Go(func() (Reply, error) { return o.Request(call, in) })
			}
			await := func(done <-chan clienttest.Result[Reply]) clienttest.Result[Reply] {
				t.Helper()
				select {
				case r := <-done:
					return r
				case <-ctx.Done():
					t.Fatal(ctx.Err())
					return clienttest.Result[Reply]{}
				}
			}
			deliver := func(m message.Message, tid uint64) {
				t.Helper()
				m.Transaction = tid
				if err := osdMapsWrite(peer, m); err != nil {
					t.Fatal(err)
				}
			}
			first := request(ctx)
			deliver(reply, peer.next(t).Transaction)
			owned := await(first)
			if owned.Err != nil || !bytes.Equal(owned.Value.RawData, reply.Data) || len(owned.Value.Operations) != len(in.Operations) {
				t.Fatal("read", owned.Err)
			}
			call, stop := context.WithCancel(ctx)
			defer stop()
			pending := request(call)
			tid := peer.next(t).Transaction
			stop()
			canceled := await(pending)
			var uncertain *messenger.OutcomeUnknownError
			if !errors.Is(canceled.Err, context.Canceled) || !errors.As(canceled.Err, &uncertain) || canceled.Value.Submission.Transaction != tid {
				t.Fatal(canceled)
			}
			for _, op := range owned.Value.Operations {
				clear(op.Data)
			}
			deliver(reply, tid)
			// A later completion orders processing of the canceled request's reply.
			last := request(ctx)
			deliver(reply, peer.next(t).Transaction)
			got := await(last)
			if got.Err != nil || !bytes.Equal(got.Value.RawData, reply.Data) {
				t.Fatal("next read", got.Err)
			}
			for i, op := range owned.Value.Operations {
				if len(op.Data) != int(in.Operations[i].Length) || !bytes.Equal(op.Data, make([]byte, len(op.Data))) {
					t.Fatal("previous read overwritten", i)
				}
			}
		})
	}
}

func TestCompoundReadRetainsPartialOutputOnError(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	in, _ := payloadVector(t, "compound", 8)
	done := clienttest.Go(func() (Reply, error) { return o.Request(ctx, in) })
	m := osdXattrSyntheticReply(t, in.Operations, [][]byte{{1, 1}, nil}, []int32{2, -5}, -5, 0)
	m.Transaction = peer.next(t).Transaction
	if err := osdMapsWrite(peer, m); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		var server *Error
		if !errors.As(got.Err, &server) || server.Code != -5 || !bytes.Equal(got.Value.RawData, []byte{1, 1}) {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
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
			for _, mode := range []string{"owned", "consumer-copy"} {
				b.Run(fmt.Sprintf("%s/%d/%s", kind, size, mode), func(b *testing.B) {
					var dst [][]byte
					if mode != "owned" {
						for _, op := range in.Operations {
							dst = append(dst, make([]byte, op.Length))
						}
					}
					ctx := b.Context()
					for b.Loop() {
						reply, err := request(ctx, in)
						if err != nil {
							b.Fatal(err)
						}
						for i, d := range dst {
							copy(d, reply.Operations[i].Data)
						}
						runtime.KeepAlive(reply)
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
