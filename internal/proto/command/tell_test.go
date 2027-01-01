package command_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"

	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestTellCommandEmptyVectorStillCarriesAuthenticatedFSID(t *testing.T) {
	fsid := [16]byte{1, 2, 3, 4}
	want := []byte{1, 2, 3, 4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	if m := command.TellCommand(fsid, nil, nil); !bytes.Equal(m.Front, want) || len(m.Data) != 0 {
		t.Fatal("empty vector omitted its count or changed the FSID", m)
	}
}

// Pinned Ceph 7f793731f1b39eb4f465e960113d2363c311b964:
// src/messages/MCommandReply.h:49-58 encodes int32 code + string status.
// MSG_COMMAND_REPLY=98, TID lives in Message's header, and raw output is data.
// This vector is independent of the command builders, TellCommand and wire.Encoder.
func TestTellReplyPinnedVector(t *testing.T) {
	header := []byte{
		9, 0, 0, 0, 0, 0, 0, 0, // sequence
		1, 2, 3, 4, 5, 6, 7, 8, // transaction
		98, 0, 127, 0, 1, 0, // type, priority, version
		0, 0, 0, 0, 0, 0, // data offset and reserved
		0, 0, 0, 0, 0, 0, 0, 0, // ACK sequence
		1, 1, 0, 0, 0, // complete flag, compatibility, reserved
	}
	front := []byte{0xea, 0xff, 0xff, 0xff, 5, 0, 0, 0, 'b', 'a', 'd', 0, 0xff}
	data := []byte{0, 0xff, 0x7a, 0}
	m, err := message.Decode([][]byte{header, front, nil, data})
	if err != nil || m.Transaction != 0x0807060504030201 || m.Sequence != 9 || m.Type != ceph.TellCommandReplyMessage || m.Version != 1 || m.CompatVersion != 1 {
		t.Fatalf("pinned reply header lost identity: message=%+v err=%v", m, err)
	}
	decoded, err := command.CommandReply(m, 1024)
	if err != nil || decoded.Code != -22 || decoded.Message != "bad\x00\xff" || !bytes.Equal(m.Data, data) {
		t.Fatalf("pinned tell reply lost signed/raw result: code=%d status=%q data=%x err=%v", decoded.Code, decoded.Message, m.Data, err)
	}
}

func TestTellReplyRejectsMalformedBoundedFront(t *testing.T) {
	const (
		codeSize     = 4
		statusOffset = codeSize + 4
	)
	valid := []byte{0, 0, 0, 0, 2, 0, 0, 0, 'o', 'k'}
	for _, tc := range []struct {
		name   string
		front  []byte
		limit  uint32
		compat uint16
		cause  error
	}{
		{"truncated-code", valid[:codeSize-1], 1024, 1, io.ErrUnexpectedEOF},
		{"truncated-status-count", valid[:statusOffset-1], 1024, 1, io.ErrUnexpectedEOF},
		{"truncated-status", valid[:len(valid)-1], 1024, 1, io.ErrUnexpectedEOF},
		{"configured-front-limit", valid, 50, 1, wire.ErrLimit},
		{"nested-status-limit", []byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff}, 1024, 1, wire.ErrLimit},
		{"future-compatibility", valid, 1024, 2, wire.ErrVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: tc.compat, Front: tc.front}
			if _, err := command.CommandReply(m, tc.limit); !errors.Is(err, tc.cause) {
				t.Fatalf("malformed tell reply accepted or misclassified: got=%v want=%v", err, tc.cause)
			}
		})
	}
	// MCommandReply has no echoed vector. Accepting an extra count would mask
	// the MON/MGR command-ack layout being accidentally used for local tell.
	trailing := append(append([]byte(nil), valid...), 0, 0, 0, 0)
	if _, err := command.CommandReply(message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Front: trailing}, 1024); err == nil {
		t.Fatal("tell reply accepted an unexpected echoed-command count")
	}
	if _, err := command.CommandReply(message.Message{Type: ceph.TellCommandMessage, Version: 1, CompatVersion: 1, Front: valid}, 1024); !errors.Is(err, message.ErrFrame) {
		t.Fatal("request type was accepted as a reply", err)
	}
}

func TestTellReplyUsesConfiguredLimitAndKeepsRawData(t *testing.T) {
	// This request-independent front has a status longer than DefaultLimit.
	// Neither the wire decoder's default nor the code sign limits this string.
	status := strings.Repeat("s", wire.DefaultLimit+1)
	front := []byte{0, 0, 0, 0x80, 1, 0, 0, 1} // min int32; status length=16MiB+1
	front = append(front, status...)
	data := []byte{0xff, 0, 1, 0xff}
	m := message.Message{Type: ceph.TellCommandReplyMessage, Version: 1, CompatVersion: 1, Front: front, Data: data}
	decoded, err := command.CommandReply(m, 32<<20)
	if err != nil || decoded.Code != -2147483648 || decoded.Message != status || !bytes.Equal(m.Data, data) {
		t.Fatalf("configured tell reply lost result: code=%d statusBytes=%d err=%v", decoded.Code, len(decoded.Message), err)
	}
	if _, err := command.CommandReply(m, wire.DefaultLimit); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("tell reply ignored the smaller configured limit", err)
	}
}
