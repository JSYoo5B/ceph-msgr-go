package osd

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A secure frame can place a short front and a large completion in one
// decrypted tail. The delivered front must not pin the data segment.
func TestWatchCompletionOwnsSeparateSegments(t *testing.T) {
	var data wire.Encoder
	data.U32(1)
	data.U64(7)
	data.U64(8)
	data.Bytes(make([]byte, 1<<20))
	data.U32(0)
	m := watchSyntheticEvent(cephosd.WatchEventComplete, 1, 2, nil, data.Data)
	var buf bytes.Buffer
	w, r := transport.NewWriter(&buf, 2<<20), transport.NewReader(&buf, 2<<20)
	key, nonce := make([]byte, 16), make([]byte, 12)
	if err := w.EnableSecure(key, nonce); err != nil {
		t.Fatal(err)
	}
	if err := r.EnableSecure(key, nonce); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(transport.Frame{Tag: transport.Message, Segments: m.Segments()}); err != nil {
		t.Fatal(err)
	}
	f, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := message.Decode(f.Segments)
	if err != nil {
		t.Fatal(err)
	}
	o := backoffUnitConnection()
	o.client.options.MaxFrameSize = 2 << 20
	stream := &WatchStream{connection: o, cookie: 1, notifier: true, changed: make(chan struct{})}
	o.watchState = &osdWatchState{streams: map[uint64]*WatchStream{1: stream}}
	if err := o.handleWatch(o.session, decoded); err != nil {
		t.Fatal(err)
	}
	clear(decoded.Front)
	clear(decoded.Data)
	slots := stream.queue
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	e, err := stream.Next(t.Context())
	if err != nil || !bytes.Equal(e.RawFront, m.Front) || !bytes.Equal(e.RawData, m.Data) || cap(e.RawFront) >= len(e.RawData) {
		t.Fatal("completion retained frame segments", err)
	}
	if len(e.Replies) != 1 || &e.Replies[0].Data[0] != &e.RawData[24] {
		t.Fatal("completion reply should view owned data")
	}
	if stream.bytes != 0 || slots[0].event.RawData != nil || slots[0].event.Replies != nil || len(o.watchState.streams) != 0 {
		t.Fatal("closed stream retained a delivered completion")
	}
}

// A one-byte incremental map still pins the complete owned envelope.
// The estimate charges it once, independently of the number of views.
func BenchmarkMapFIFORetention(b *testing.B) {
	o := backoffUnitConnection()
	o.client.core.FSID[0] = 1
	o.client.options.MaxFrameSize = 8 << 20
	o.client.options.MaxBufferedOSDMapBytes = 8 << 20
	o.mapChanged = make(chan struct{})
	m := osdMapsMessage(4, o.client.core.FSID, []cephmaps.OSDBlob{{Epoch: 1, Data: []byte{1}}}, []cephmaps.OSDBlob{{Epoch: 2, Data: make([]byte, 4<<20)}})
	for b.Loop() {
		if err := o.handleMap(o.session, m); err != nil {
			b.Fatal(err)
		}
		if err := o.handleMap(o.session, m); !errors.Is(err, ErrMapOverflow) {
			b.Fatal("missing overflow", err)
		}
		slots := o.mapQueue
		b.ReportMetric(float64(o.mapBytes), "charged-B")
		batch, err := o.NextMap(b.Context())
		if err != nil || o.mapBytes != 0 || slots[0].batch.RawFront != nil || slots[0].batch.FullMaps != nil {
			b.Fatal("map queue retained delivered data", err)
		}
		if &batch.IncrementalMaps[0].Data[0] != &batch.RawFront[28] || &batch.RawFront[0] == &m.Front[0] {
			b.Fatal("unexpected map ownership")
		}
		b.ReportMetric(float64(cap(batch.RawFront)), "view-backing-B")
	}
}

// Drain the FIFO before shutdown so only the admission gate retains
// receipts. The backing count excludes decoded strings and map overhead.
func BenchmarkBackoffShutdown(b *testing.B) {
	var msgs []message.Message
	for id := range 32 {
		cursor := cephosd.PGCursor{Object: strings.Repeat("x", 1024), Pool: 7, Snap: cephosd.NoSnap}
		m, err := osdproto.EncodeBackoff(osdproto.Backoff{PG: osdproto.PG{Pool: 7}, Shard: -1, MapEpoch: 1, ID: uint64(id + 1), Op: cephosd.BackoffBlock, Begin: cursor, End: cursor}, 4096)
		if err != nil {
			b.Fatal(err)
		}
		msgs = append(msgs, m)
	}
	o := backoffUnitConnection()
	for b.Loop() {
		s := newOSDBackoffState(1 << 20)
		o.backoffState = s
		for _, m := range msgs {
			if err := o.handleBackoff(o.session, m); err != nil {
				b.Fatal(err)
			}
			if _, err := o.NextBackoff(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(s.activeBytes), "charged-B")
		s.stop(io.EOF)
		retained := 0
		for _, entry := range s.active {
			retained += cap(entry.receipt.block.RawFront)
		}
		b.ReportMetric(float64(retained), "stopped-front-B")
	}
}

func TestTerminalBackoffReleasesGateAndDrainsQueue(t *testing.T) {
	o := backoffUnitConnection()
	s := o.backoffState
	if err := s.accept(o, backoffUnitControl(t, 1, cephosd.BackoffBlock), 11, 7); err != nil {
		t.Fatal(err)
	}
	slots := s.queue
	s.stop(io.EOF)
	if len(s.active) != 0 || s.activeBytes != 0 {
		t.Fatal("terminal gate retained receipts", s.activeBytes)
	}
	e, err := o.NextBackoff(t.Context())
	if err != nil || e.receipt == nil || slots[0].event.receipt != nil || s.bytes != 0 {
		t.Fatal("terminal drain", err)
	}
	if err := o.AckBackoff(t.Context(), e); !errors.Is(err, io.EOF) {
		t.Fatal("ACK lost terminal cause", err)
	}
}
