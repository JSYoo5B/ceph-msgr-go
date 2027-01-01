package messenger

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

type batchSink struct {
	net.Conn
	bytes.Buffer
	writes int
	fail   error
}

func (c *batchSink) Write(p []byte) (int, error) {
	c.writes++
	if c.fail != nil {
		return 0, c.fail
	}
	return c.Buffer.Write(p)
}
func (c *batchSink) Read(p []byte) (int, error)       { return c.Buffer.Read(p) }
func (c *batchSink) SetWriteDeadline(time.Time) error { return nil }

func TestLinkJoinsReadyFramesAndCarriesAck(t *testing.T) {
	r := decisionRegistry(t, StatefulServer)
	l := decisionLink(r, linkReady)
	sink := new(batchSink)
	tr := &Transport{Conn: sink, writer: transport.NewWriter(sink, 0)}
	l.inSeq, l.ackDue = 7, true
	for i := range byte(3) {
		if _, err := l.Send(t.Context(), 1, ping(i)); err != nil {
			t.Fatal(err)
		}
	}
	if wrote, err := l.writeBatch(tr, l.attempt); !wrote || err != nil || sink.writes != 1 {
		t.Fatal("batch", wrote, err, sink.writes)
	}
	reader := transport.NewReader(sink, 0)
	for i := range byte(3) {
		f, err := reader.Read()
		if err != nil {
			t.Fatal(err)
		}
		m, err := transport.DecodeMessage(f)
		if err != nil || m.AckSequence != 7 || m.Sequence != uint64(i+1) || m.Front[0] != i {
			t.Fatal("message or piggyback", m, err)
		}
	}
	if wrote, err := l.writeBatch(tr, l.attempt); wrote || err != nil || sink.Len() != 0 {
		t.Fatal("redundant ACK", wrote, err)
	}
	if !l.received(l.attempt, message.Message{Sequence: 8}) {
		t.Fatal("receive")
	}
	if wrote, err := l.writeBatch(tr, l.attempt); !wrote || err != nil {
		t.Fatal("immediate ACK", err)
	}
	f, err := reader.Read()
	if err != nil || f.Tag != transport.Ack || binary.LittleEndian.Uint64(f.Segments[0]) != 8 {
		t.Fatal("standalone ACK", f, err)
	}
}

func TestLinkBatchFailureLeavesLargeSendQueued(t *testing.T) {
	r := decisionRegistry(t, StatefulServer)
	l := decisionLink(r, linkReady)
	sink := &batchSink{fail: io.ErrClosedPipe}
	tr := &Transport{Conn: sink, writer: transport.NewWriter(sink, 0)}
	for _, m := range []message.Message{ping(1), ping(2), {Data: make([]byte, 32<<10)}} {
		if _, err := l.Send(t.Context(), 1, m); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.writeBatch(tr, l.attempt); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("flush error", err)
	}
	l.fault(l.attempt)
	if len(l.queue) != 3 || l.queue[0].seq != 1 || l.queue[1].seq != 2 || l.queue[2].written {
		t.Fatal("failed batch did not preserve attempts and order")
	}
}
