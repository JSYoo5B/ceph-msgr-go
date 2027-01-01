package command_test

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMgrCommandRequestAndReply(t *testing.T) {
	var fsid [16]byte
	fsid[0] = 7
	for _, typ := range []uint16{ceph.MgrCommandMessage, ceph.TellCommandMessage} {
		m := message.Message{Transaction: 5, Type: typ, Version: 1, CompatVersion: 1, Front: prototest.Cat(fsid[:], prototest.LE32(1), prototest.Str("{}")), Data: []byte{0, 255}}
		c, err := command.DecodeMgrCommandRequest(m, 1<<20)
		if err != nil || c.FSID != fsid || !reflect.DeepEqual(c.Command, []string{"{}"}) {
			t.Fatal("command", c, err)
		}
		reply, err := command.CommandReplyFor(typ, 5, ceph.Result{Code: -22, Message: "bad", Data: []byte{1, 2}}, 1<<20)
		want := map[uint16]uint16{ceph.MgrCommandMessage: ceph.MgrCommandReplyMessage, ceph.TellCommandMessage: ceph.TellCommandReplyMessage}[typ]
		if err != nil || reply.Type != want || reply.Transaction != 5 || reply.Version != 1 || reply.CompatVersion != 1 ||
			!bytes.Equal(reply.Front, prototest.Cat(prototest.LE32(uint32(0xffffffea)), prototest.Str("bad"))) || !bytes.Equal(reply.Data, []byte{1, 2}) {
			t.Fatal("reply", reply, err)
		}
		if decoded, err := command.CommandReply(reply, 1<<20); err != nil || decoded.Code != -22 || decoded.Message != "bad" {
			t.Fatal("the client's reply decoder reads the reply", decoded.Code, decoded.Message, err)
		}
	}
	if _, err := command.CommandReplyFor(ceph.MgrOpenMessage, 5, ceph.Result{Code: 0, Message: "", Data: nil}, 1<<20); !errors.Is(err, message.ErrFrame) {
		t.Fatal("reply to a non-command")
	}
	if r, err := command.CommandReplyFor(ceph.MgrCommandMessage, 0, ceph.Result{Code: 0, Message: "", Data: nil}, 1<<20); err != nil || r.Transaction != 0 {
		t.Fatal("a native client's first command has TID 0", r, err)
	}
	if _, err := command.CommandReplyFor(ceph.MgrCommandMessage, 1, ceph.Result{Code: 0, Message: "", Data: make([]byte, 64)}, 32); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("oversized reply", err)
	}
	if _, err := command.DecodeMgrCommandRequest(message.Message{Type: ceph.MgrCommandMessage, Version: 1, CompatVersion: 2, Front: prototest.Cat(fsid[:], prototest.LE32(0))}, 1<<20); !errors.Is(err, message.ErrFrame) {
		t.Fatal("compat 2 command", err)
	}
}
