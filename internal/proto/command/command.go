// Package command holds the command messages a client sends to a daemon
// (MMonCommand, MMgrCommand and MCommand), the daemon-side decoding of
// MMgrCommand and MCommand, and the command replies.
package command

import (
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MgrCommandRequest is a received MMgrCommand or MCommand: the FSID field
// (zero from a client's MMgrCommand, the cluster FSID in a tell MCommand)
// and the command strings. The bulk input is the message's data segment.
type MgrCommandRequest struct {
	FSID    ceph.FSID
	Command []string
}

// DecodeMgrCommandRequest reads a received MMgrCommand or MCommand (header
// version at least 1, compat at most 1, empty middle). Its data segment is
// the command's bulk input; Transaction is the TID a reply must carry.
func DecodeMgrCommandRequest(m message.Message, limit uint32) (c MgrCommandRequest, err error) {
	defer codec.WrapDecode("command", &err)
	if m.Type != ceph.MgrCommandMessage && m.Type != ceph.TellCommandMessage {
		return c, message.ErrFrame
	}
	d, err := codec.FrontDecoder(m, m.Type, 1, 0xffff, limit)
	if err != nil {
		return c, err
	}
	copy(c.FSID[:], d.Raw(16))
	c.Command = codec.DecodeStrings(d, maxMgrCommandWords)
	if err := d.Done(); err != nil {
		return MgrCommandRequest{}, err
	}
	return c, nil
}

// CommandReplyFor builds the reply of the received command family: an
// MMgrCommandReply for MMgrCommand, an MCommandReply for MCommand, header
// 1/1, carrying the request's TID (zero included: a native MgrClient's
// CommandTable numbers its first command 0, ceph/ceph/blob/v20.2.4/src/common/CommandTable.h), the signed result (errorcode32_t: Linux
// errno values on the wire), the status string and the bulk output as the
// data segment. The whole message (the 41-byte message header, the result,
// the status and the output) must fit limit; a larger one is refused with
// wire.ErrLimit before the front is built or the output copied.
func CommandReplyFor(request uint16, transaction uint64, result int32, status string, output []byte, limit uint32) (message.Message, error) {
	typ := ceph.MgrCommandReplyMessage
	switch request {
	case ceph.MgrCommandMessage:
	case ceph.TellCommandMessage:
		typ = ceph.TellCommandReplyMessage
	default:
		return message.Message{}, fmt.Errorf("%w: type %d is not a command", message.ErrFrame, request)
	}
	if 41+4+4+uint64(len(status))+uint64(len(output)) > uint64(limit) {
		return message.Message{}, wire.ErrLimit
	}
	e := wire.Encoder{}
	e.U32(uint32(result))
	e.String(status)
	return message.Message{Transaction: transaction, Type: typ, Version: 1, CompatVersion: 1, Priority: 127, Front: e.Data, Data: slices.Clone(output)}, nil
}

func CommandMessage(mgr bool, fsid [16]byte, commands []string, input []byte) message.Message {
	e := wire.Encoder{}
	typ := ceph.MonCommandMessage
	if mgr {
		typ = ceph.MgrCommandMessage
	} else {
		codec.PaxosPrefix(&e, 0)
	}
	e.Raw(fsid[:])
	e.U32(uint32(len(commands)))
	for _, cmd := range commands {
		e.String(cmd)
	}
	return message.Message{Type: typ, Version: 1, Front: e.Data, Data: input, Priority: 127}
}

// TellCommand encodes Tentacle's daemon-local MCommand. The caller supplies
// the authenticated FSID; Session.Call assigns the transaction in the header.
func TellCommand(fsid [16]byte, commands []string, input []byte) message.Message {
	e := wire.Encoder{}
	e.Raw(fsid[:])
	e.U32(uint32(len(commands)))
	for _, command := range commands {
		e.String(command)
	}
	return message.Message{Type: ceph.TellCommandMessage, Version: 1, Front: e.Data, Data: input, Priority: 127}
}

func CommandReply(m message.Message, limit uint32) (int32, string, error) {
	d := wire.NewDecoderLimit(m.Front, limit)
	if m.Type == ceph.MonCommandReplyMessage {
		d.U64()
		d.U16()
		d.U64()
	} else if m.Type != ceph.MgrCommandReplyMessage && m.Type != ceph.TellCommandReplyMessage {
		return 0, "", message.ErrFrame
	}
	if m.CompatVersion > 1 {
		return 0, "", wire.ErrVersion
	}
	code, text := int32(d.U32()), d.String()
	if m.Type == ceph.MonCommandReplyMessage {
		n := d.Count(4, 1024)
		for i := 0; i < n; i++ {
			_ = d.Bytes()
		}
	}
	return code, text, d.Done()
}

const maxMgrCommandWords = 1024
