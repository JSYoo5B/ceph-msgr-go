package messenger

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// An established session refuses peer frames that break the msgr2.1 sequence
// and control-frame contracts, instead of guessing: a message with sequence 0
// or acknowledging messages never sent, an ACK beyond the sent sequence, a
// KEEPALIVE2, KEEPALIVE2_ACK or ACK whose payload is not one 8-byte segment,
// and a handshake or unknown tag after the session is established. Each
// failure is terminal and publishes message.ErrFrame.
func TestEstablishedSessionRefusesMalformedPeerFrames(t *testing.T) {
	u64 := func(v uint64) []byte { e := wire.Encoder{}; e.U64(v); return e.Data }
	for _, tc := range []struct {
		name  string
		frame transport.Frame
	}{
		{"message sequence zero", transport.MessageFrame(message.Message{Type: ceph.MonCommandReplyMessage, Sequence: 0})},
		{"message acknowledges unsent", transport.MessageFrame(message.Message{Type: ceph.MonCommandReplyMessage, Sequence: 1, AckSequence: 1})},
		{"ACK beyond sent", transport.Frame{Tag: transport.Ack, Segments: [][]byte{u64(1)}}},
		{"ACK short", transport.Frame{Tag: transport.Ack, Segments: [][]byte{make([]byte, 4)}}},
		{"ACK two segments", transport.Frame{Tag: transport.Ack, Segments: [][]byte{u64(0), {1}}}},
		{"KEEPALIVE2 short", transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{make([]byte, 7)}}},
		{"KEEPALIVE2 long", transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{make([]byte, 9)}}},
		{"KEEPALIVE2_ACK short", transport.Frame{Tag: transport.KeepaliveAck, Segments: [][]byte{make([]byte, 4)}}},
		{"HELLO after establishment", transport.Frame{Tag: transport.Hello, Segments: [][]byte{{1}}}},
		{"SESSION_RESET after establishment", transport.Frame{Tag: transport.SessionReset, Segments: [][]byte{{1}}}},
		{"COMPRESSION_DONE after establishment", transport.Frame{Tag: transport.CompressionDone, Segments: [][]byte{{1}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, reader, writer := testSession(t)
			s.config.KeepaliveInterval = time.Hour
			s.config.KeepaliveTimeout = 2 * time.Hour
			go func() {
				for {
					if _, err := reader.Read(); err != nil {
						return
					}
				}
			}()
			s.Start()
			if err := writer.Write(tc.frame); err != nil {
				t.Fatal(err)
			}
			select {
			case <-s.Done():
			case <-time.After(3 * time.Second):
				t.Fatal("malformed frame did not end the session")
			}
			if err := s.Err(); !errors.Is(err, message.ErrFrame) {
				t.Fatalf("got %v, want message.ErrFrame", err)
			}
			if s.received.Load() != 0 {
				t.Fatalf("refused frame advanced the received sequence to %d", s.received.Load())
			}
		})
	}
}
