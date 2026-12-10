package session

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// An established session refuses peer frames that break the msgr2.1 sequence
// and control-frame contracts, instead of guessing: a message with sequence 0
// or acknowledging messages never sent, an ACK beyond the sent sequence, a
// KEEPALIVE2, KEEPALIVE2_ACK or ACK whose payload is not one 8-byte segment,
// and a handshake or unknown tag after the session is established. Each
// failure is terminal and publishes msgr.ErrFrame.
func TestEstablishedSessionRefusesMalformedPeerFrames(t *testing.T) {
	u64 := func(v uint64) []byte { e := wire.Encoder{}; e.U64(v); return e.Data }
	for _, tc := range []struct {
		name  string
		frame msgr.Frame
	}{
		{"message sequence zero", msgr.MessageFrame(message.Message{Type: msgr.MonCommandReplyMessage, Sequence: 0})},
		{"message acknowledges unsent", msgr.MessageFrame(message.Message{Type: msgr.MonCommandReplyMessage, Sequence: 1, AckSequence: 1})},
		{"ACK beyond sent", msgr.Frame{Tag: msgr.Ack, Segments: [][]byte{u64(1)}}},
		{"ACK short", msgr.Frame{Tag: msgr.Ack, Segments: [][]byte{make([]byte, 4)}}},
		{"ACK two segments", msgr.Frame{Tag: msgr.Ack, Segments: [][]byte{u64(0), {1}}}},
		{"KEEPALIVE2 short", msgr.Frame{Tag: msgr.Keepalive, Segments: [][]byte{make([]byte, 7)}}},
		{"KEEPALIVE2 long", msgr.Frame{Tag: msgr.Keepalive, Segments: [][]byte{make([]byte, 9)}}},
		{"KEEPALIVE2_ACK short", msgr.Frame{Tag: msgr.KeepaliveAck, Segments: [][]byte{make([]byte, 4)}}},
		{"HELLO after establishment", msgr.Frame{Tag: msgr.Hello, Segments: [][]byte{{1}}}},
		{"SESSION_RESET after establishment", msgr.Frame{Tag: msgr.SessionReset, Segments: [][]byte{{1}}}},
		{"COMPRESSION_DONE after establishment", msgr.Frame{Tag: msgr.CompressionDone, Segments: [][]byte{{1}}}},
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
			if err := s.Err(); !errors.Is(err, msgr.ErrFrame) {
				t.Fatalf("got %v, want msgr.ErrFrame", err)
			}
			if s.received.Load() != 0 {
				t.Fatalf("refused frame advanced the received sequence to %d", s.received.Load())
			}
		})
	}
}
