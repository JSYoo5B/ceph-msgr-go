package osd

import (
	"bytes"
	"context"
	"errors"
	"net"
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
	peer := &osdTestPeer{ready: make(chan struct{}), done: make(chan struct{}), requests: make(chan message.Message, 1)}
	opts.DialContext = func(_ context.Context, _, endpoint string) (net.Conn, error) {
		client, server := net.Pipe()
		if endpoint != "192.0.2.1:6804" {
			clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: 20, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeOSD})
			return client, nil
		}
		gate.Conn, peer.conn = client, server
		peertest.Run(t, server, func() error { return peer.serve(clienttest.Peer{}) })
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
