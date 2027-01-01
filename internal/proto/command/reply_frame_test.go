package command_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Assemble the pinned MMonCommandAck/MMgrCommandReply payload layout directly,
// rather than using the command builders or the command reply decoder as an oracle.
func commandReplyPayload(mon bool, code int32, status string, commands ...string) []byte {
	var front []byte
	if mon {
		const paxosHeaderSize = 18
		front = make([]byte, paxosHeaderSize)
	}
	front = binary.LittleEndian.AppendUint32(front, uint32(code))
	front = binary.LittleEndian.AppendUint32(front, uint32(len(status)))
	front = append(front, status...)
	if mon {
		front = binary.LittleEndian.AppendUint32(front, uint32(len(commands)))
		for _, command := range commands {
			front = binary.LittleEndian.AppendUint32(front, uint32(len(command)))
			front = append(front, command...)
		}
	}
	return front
}

func TestCommandReplyUsesConfiguredFrameLimit(t *testing.T) {
	const frameLimit = 32 << 20
	for _, mon := range []bool{true, false} {
		name, typ := "MGR/status", ceph.MgrCommandReplyMessage
		status, commands := strings.Repeat("s", wire.DefaultLimit+1), []string(nil)
		if mon {
			name, typ = "MON/echoed-command", ceph.MonCommandReplyMessage
			// MMonCommandAck echoes the original command, including whitespace.
			status = "server rejected command"
			commands = []string{`{"prefix":"status"}` + strings.Repeat(" ", wire.DefaultLimit)}
		}
		t.Run(name, func(t *testing.T) {
			data := []byte{0, 0xff, 0, 1}
			m := message.Message{Type: typ, Version: 1, CompatVersion: 1, Front: commandReplyPayload(mon, -22, status, commands...), Data: data}
			var stream bytes.Buffer
			if err := transport.NewWriter(&stream, frameLimit).Write(transport.MessageFrame(m)); err != nil {
				t.Fatal("reply should fit the configured frame limit", err)
			}
			f, err := transport.NewReader(&stream, frameLimit).Read()
			if err != nil {
				t.Fatal(err)
			}
			got, err := transport.DecodeMessage(f)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := command.CommandReply(got, frameLimit)
			if err != nil || decoded.Code != -22 || decoded.Message != status || !bytes.Equal(got.Data, data) {
				t.Fatalf("valid bounded reply lost its server result: code=%d status-length=%d err=%v", decoded.Code, len(decoded.Message), err)
			}
			if _, err := command.CommandReply(got, wire.DefaultLimit); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("smaller configured limit was ignored", err)
			}
		})
	}
}

func TestCommandReplyRejectsTruncatedEchoedCommand(t *testing.T) {
	front := commandReplyPayload(true, 0, "ok", "echo")
	m := message.Message{Type: ceph.MonCommandReplyMessage, Version: 1, CompatVersion: 1, Front: front[:len(front)-1]}
	if _, err := command.CommandReply(m, 32<<20); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("truncated command was accepted", err)
	}
	// A permitted frame size still bounds the nested command length.
	commandLengthOffset := len(front) - len("echo") - 4
	binary.LittleEndian.PutUint32(m.Front[commandLengthOffset:], (32<<20)+1)
	if _, err := command.CommandReply(m, 32<<20); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("oversized nested command was accepted", err)
	}
}
