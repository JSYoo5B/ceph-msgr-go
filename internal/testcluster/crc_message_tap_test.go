package testcluster

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func tapFrame(t *testing.T, f transport.Frame) []byte {
	t.Helper()
	var out bytes.Buffer
	if err := transport.NewWriter(&out, 1<<20).Write(f); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}
func TestCRCMessageTapFragmentedFramesFilterAuthAndOwnSnapshots(t *testing.T) {
	local, peer := net.Pipe()
	defer cleanuptest.Close(local)
	defer cleanuptest.Close(peer)
	tap := &CRCMessageTapConn{Conn: local}
	for _, c := range []net.Conn{local, peer} {
		if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	transfer := func(dst, src net.Conn, stream []byte) {
		t.Helper()
		size := len(stream)
		done := make(chan error, 1)
		go func() {
			for len(stream) > 0 {
				n := min(3, len(stream))
				if err := transport.WriteFull(src, stream[:n]); err != nil {
					done <- err
					return
				}
				stream = stream[n:]
			}
			done <- nil
		}()
		if _, err := io.ReadFull(dst, make([]byte, size)); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	request := message.Message{Type: ceph.OSDOpMessage, Version: 9, CompatVersion: 3, Transaction: 77, Front: []byte{0, 255, 128}, Data: []byte("fixture")}
	reply := message.Message{Type: ceph.OSDOpReplyMessage, Version: 8, CompatVersion: 2, Transaction: 77, Front: []byte{1}}
	out, in := tapFrame(t, transport.MessageFrame(request)), tapFrame(t, transport.MessageFrame(reply))
	transfer(peer, tap, out)
	transfer(tap, peer, in)
	if got, err := tap.Snapshot(); err != nil || len(got) != 0 {
		t.Fatal("tap recorded before Arm", len(got), err)
	}
	tap.Arm()
	auth := tapFrame(t, transport.MessageFrame(message.Message{Type: ceph.AuthMessage, Version: 1, Front: []byte("private-auth-frame-not-recorded")}))
	transfer(peer, tap, append(auth, out...))
	transfer(tap, peer, in)
	records, err := tap.Snapshot()
	if err != nil || len(records) != 2 || records[0].Direction != "outgoing" || records[0].Message.Version != 9 || records[0].Message.Transaction != 77 || !bytes.Equal(records[0].Message.Front, request.Front) || records[1].Direction != "incoming" || records[1].Message.Version != 8 {
		t.Fatal("actual CRC frames or direction lost", len(records), err)
	}
	records[0].Message.Front[0] = 7
	fresh, _ := tap.Snapshot()
	if fresh[0].Message.Front[0] != 0 {
		t.Fatal("tap snapshot aliases owned frame")
	}
}
func TestCRCMessageTapRejectsCorruptOrUnboundedObservation(t *testing.T) {
	raw := tapFrame(t, transport.MessageFrame(message.Message{Type: 42, Version: 9, CompatVersion: 3, Front: []byte("fixture")}))
	raw[31] ^= 1 // Corrupt the preamble CRC, not an unused trailing segment CRC.
	tap := &CRCMessageTapConn{}
	tap.capture("outgoing", raw, true)
	if _, err := tap.Snapshot(); err == nil {
		t.Fatal("corrupt captured frame accepted")
	}
	tap = &CRCMessageTapConn{}
	tap.capture("outgoing", make([]byte, (1<<20)+1), true)
	if _, err := tap.Snapshot(); err == nil {
		t.Fatal("unbounded pending capture accepted")
	}
}
