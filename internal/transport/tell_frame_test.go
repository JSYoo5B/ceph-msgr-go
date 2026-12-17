package transport

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"io"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MCommand.h:47-56 encodes UUID bytes and vector<string> without Paxos fields.
// Message.h:120-121 and 340 use request97/reply98 and version 1. Message::encode writes compat 1.
func TestTellCommandPinnedVector(t *testing.T) {
	fsid := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	front := []byte{
		0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
		3, 0, 0, 0, // vector count
		1, 0, 0, 0, 'x', // byte length + first command
		2, 0, 0, 0, 0xc3, 0xa9, // UTF-8 byte length, not rune count
		0, 0, 0, 0, // empty final command
	}
	input := []byte{0, 0xff, 1, 0}
	m := command.TellCommand(fsid, []string{"x", "é", ""}, input)
	if ceph.TellCommandMessage != 97 || ceph.TellCommandReplyMessage != 98 || m.Type != 97 || m.Version != 1 || m.CompatVersion != 1 || m.Priority != 127 || m.Transaction != 0 || len(m.Middle) != 0 || !bytes.Equal(m.Front, front) || !bytes.Equal(m.Data, input) {
		t.Fatalf("tell request disagrees with pinned byte vector: %+v", m)
	}
	// TID is session-owned, distinct from both the command front and raw input.
	m.Sequence, m.Transaction, m.AckSequence = 5, 0x0807060504030201, 3
	header := []byte{
		5, 0, 0, 0, 0, 0, 0, 0,
		1, 2, 3, 4, 5, 6, 7, 8,
		97, 0, 127, 0, 1, 0,
		0, 0, 0, 0, 0, 0,
		3, 0, 0, 0, 0, 0, 0, 0,
		1, 1, 0, 0, 0,
	}
	f := MessageFrame(m)
	if len(f.Segments) != 4 || !bytes.Equal(f.Segments[0], header) || !bytes.Equal(f.Segments[1], front) || len(f.Segments[2]) != 0 || !bytes.Equal(f.Segments[3], input) {
		t.Fatal("tell framing moved TID, front, or binary input")
	}
	var output bytes.Buffer
	const total = uint32(41 + 35 + 4) // fixed header, independently specified front, data
	if err := NewWriter(&output, total).Write(f); err != nil {
		t.Fatal("exact frame limit rejected tell input", err)
	}
	if err := NewWriter(io.Discard, total-1).Write(f); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("tell input exceeded its frame limit without rejection", err)
	}
}
