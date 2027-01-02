package command

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	prototest.CheckFrameLimit(t, "MMgrCommandReply", func(limit uint32) (message.Message, error) {
		return CommandReplyFor(ceph.MgrCommandMessage, 7, ceph.Result{Code: -22, Message: "bad request", Data: make([]byte, 1024)}, limit)
	})
	prototest.CheckFrameLimit(t, "MCommandReply", func(limit uint32) (message.Message, error) {
		return CommandReplyFor(ceph.TellCommandMessage, 7, ceph.Result{Code: -22, Message: "bad request", Data: make([]byte, 1024)}, limit)
	})
	prototest.CheckFrameLimit(t, "MCommandReply without status or output", func(limit uint32) (message.Message, error) {
		return CommandReplyFor(ceph.TellCommandMessage, 0, ceph.Result{Code: 0, Message: "", Data: nil}, limit)
	})
}
