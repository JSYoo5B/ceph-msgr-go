package msgr

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Two independent bufferlists, not a JSON parser or a product encoder round
// trip: MON status {"name":"a"}, then distinct opaque health bytes ff/NUL/LF.
const digestVector = `0c000000 7b226e616d65223a2261227d 03000000 ff000a`

func TestDigestSubscriptionIndependentVector(t *testing.T) {
	want := configLiteral(t, `
03000000
09000000 6d6772646967657374 0000000000000000 00
06000000 6d67726d6170 0000000000000000 00
06000000 6d6f6e6d6170 0000000000000000 00
00000000
`)
	msg := DigestSubscribe("")
	if msg.Type != 15 || msg.Version != 3 || msg.CompatVersion != 1 || msg.Priority != 127 || msg.Transaction != 0 || !bytes.Equal(msg.Front, want) || len(msg.Middle) != 0 || len(msg.Data) != 0 {
		t.Fatal("digest subscription changed its continuous start, maps or empty hostname")
	}
}

func TestDecodeDigestIndependentVectorOwnsRawBuffers(t *testing.T) {
	front := configLiteral(t, digestVector)
	// Message's default version is 1; encode resolves default compatibility
	// zero to version 1. This literal Messenger header carries that wire form.
	header := configLiteral(t, `0000000000000000000000000000000005077f00010000000000000000000000000000000101000000`)
	msg, err := DecodeMessage(Frame{Tag: Message, Segments: [][]byte{header, front}})
	if err != nil || msg.Type != 0x705 || msg.Version != 1 || msg.CompatVersion != 1 {
		t.Fatal("native digest header changed", msg, err)
	}
	digest, err := DecodeDigest(msg, uint32(len(front)+41))
	if err != nil || !bytes.Equal(digest.MonStatus, []byte(`{"name":"a"}`)) || !bytes.Equal(digest.Health, []byte{0xff, 0, '\n'}) {
		t.Fatal("digest bufferlist order or raw bytes changed", digest, err)
	}
	clear(front)
	if !bytes.Equal(digest.MonStatus, []byte(`{"name":"a"}`)) || !bytes.Equal(digest.Health, []byte{0xff, 0, '\n'}) {
		t.Fatal("digest retained the Messenger receive buffer")
	}
	digest.MonStatus[0], digest.Health[0] = 'x', 'y'
	next, err := DecodeDigest(message.Message{Type: 0x705, Version: 1, CompatVersion: 1, Front: configLiteral(t, digestVector)}, 4096)
	if err != nil || !bytes.Equal(next.MonStatus, []byte(`{"name":"a"}`)) || !bytes.Equal(next.Health, []byte{0xff, 0, '\n'}) {
		t.Fatal("caller mutation changed another digest", next, err)
	}
	empty, err := DecodeDigest(message.Message{Type: 0x705, Version: 1, CompatVersion: 1, Front: configLiteral(t, `00000000 00000000`)}, 49)
	if err != nil || len(empty.MonStatus) != 0 || len(empty.Health) != 0 {
		t.Fatal("empty bufferlists acquired a JSON/schema requirement", empty, err)
	}
}

func TestDecodeDigestFrontContract(t *testing.T) {
	for _, test := range []struct {
		name   string
		modify func(*message.Message)
		limit  uint32
		cause  error
	}{
		{"wrong message type", func(m *message.Message) { m.Type = 0x703 }, 4096, nil},
		{"unsupported compatibility", func(m *message.Message) { m.Version, m.CompatVersion = 2, 2 }, 4096, wire.ErrVersion},
		{"short second length", func(m *message.Message) { m.Front = m.Front[:19] }, 4096, io.ErrUnexpectedEOF},
		{"short second buffer", func(m *message.Message) { m.Front = m.Front[:len(m.Front)-1] }, 4096, io.ErrUnexpectedEOF},
		{"trailing bytes", func(m *message.Message) { m.Front = append(m.Front, 0) }, 4096, nil},
		{"unexpected middle", func(m *message.Message) { m.Middle = []byte{0} }, 4096, nil},
		{"unexpected data", func(m *message.Message) { m.Data = []byte{0} }, 4096, nil},
		{"logical frame limit", func(m *message.Message) {}, 63, wire.ErrLimit},
	} {
		t.Run(test.name, func(t *testing.T) {
			message := message.Message{Type: 0x705, Version: 1, CompatVersion: 1, Front: configLiteral(t, digestVector)}
			test.modify(&message)
			digest, err := DecodeDigest(message, test.limit)
			if digest.MonStatus != nil || digest.Health != nil || !errors.Is(err, ErrFrame) || (test.cause != nil && !errors.Is(err, test.cause)) {
				t.Fatal("invalid front exposed a partial digest or lost its wire cause", digest, err)
			}
		})
	}
}
