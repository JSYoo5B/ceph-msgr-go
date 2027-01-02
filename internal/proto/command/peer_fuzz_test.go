package command

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephcommand "github.com/JSYoo5B/ceph-msgr-go/ceph/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func FuzzPeerMessages(f *testing.F) {
	seeds := prototest.NativeMessages(f, "../mgr/testdata/mgr-messages-native-provenance.json", "../mon/testdata/mon-service-native-provenance.json")
	prototest.FuzzMessages(f, seeds, func(t *testing.T, m message.Message) {
		switch m.Type {
		case ceph.MgrCommandMessage, ceph.TellCommandMessage:
			prototest.CheckRoundTrip(t, m, DecodeMgrCommandRequest, func(v cephcommand.MgrCommandRequest, _ uint32) (message.Message, error) {
				encode := MgrCommand
				if m.Type == ceph.TellCommandMessage {
					encode = TellCommand
				}
				return encode(v.FSID, v.Command, m.Data), nil
			})
		case ceph.MgrCommandReplyMessage, ceph.TellCommandReplyMessage:
			request := ceph.MgrCommandMessage
			if m.Type == ceph.TellCommandReplyMessage {
				request = ceph.TellCommandMessage
			}
			prototest.CheckRoundTrip(t, m, CommandReply, func(v ceph.Result, n uint32) (message.Message, error) {
				return CommandReplyFor(request, m.Transaction, v, n)
			})
		case ceph.MonCommandReplyMessage:
			prototest.CheckPeer(t, m, CommandReply)
		}
		result, err := TargetReply(m, prototest.PeerLimit)
		if !bytes.Equal(result.Data, m.Data) || err == nil && m.Type != ceph.TellCommandReplyMessage {
			t.Fatal("target reply lost data or accepted a foreign type")
		}
	})
}
