package mon

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	prototest.CheckFrameLimit(t, "MMonSubscribe", func(limit uint32) (message.Message, error) {
		return SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap", Start: 5}}, "host", limit)
	})
	structure := []byte{1, 1, 0, 0, 0, 0}
	prototest.CheckFrameLimit(t, "MAuthReply", func(limit uint32) (message.Message, error) { return EncodeMonAuthReply(cephmon.MonAuthReply{}, limit) })
	prototest.CheckFrameLimit(t, "MMonSubscribeAck", func(limit uint32) (message.Message, error) {
		return EncodeMonSubscribeAck(cephmon.MonSubscribeAck{}, limit)
	})
	prototest.CheckFrameLimit(t, "MCommandReply", func(limit uint32) (message.Message, error) {
		return EncodeMonCommandReply(0, "ok", []byte("data"), limit)
	})
	prototest.CheckFrameLimit(t, "MStatfsReply", func(limit uint32) (message.Message, error) {
		return EncodeMonStatfsReply(cephmon.StatfsReplyResult{}, limit)
	})
	prototest.CheckFrameLimit(t, "MPoolOpReply", func(limit uint32) (message.Message, error) {
		return EncodeMonPoolOpReply(cephmon.MonPoolOpReply{}, limit)
	})
	prototest.CheckFrameLimit(t, "MMonMap", func(limit uint32) (message.Message, error) { return EncodeMonMap(nil, ^uint64(0), limit) })
	prototest.CheckFrameLimit(t, "MMDSMap", func(limit uint32) (message.Message, error) {
		return EncodeMonMDSMap(cephmon.MonMDSMap{}, ^uint64(0), limit)
	})
	prototest.CheckFrameLimit(t, "MFSMap", func(limit uint32) (message.Message, error) { return EncodeMonFSMap(false, 1, structure, limit) })
	prototest.CheckFrameLimit(t, "MMgrMap", func(limit uint32) (message.Message, error) {
		return EncodeMonMapStructure(ceph.MgrMapMessage, structure, limit)
	})
	prototest.CheckFrameLimit(t, "MNVMeofGwMap", func(limit uint32) (message.Message, error) { return EncodeMonNVMeofGwMap(1, nil, limit) })
	prototest.CheckFrameLimit(t, "MOSDMap", func(limit uint32) (message.Message, error) {
		return EncodeMonOSDMap(func(uint32) (message.Message, error) {
			return message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 3, Front: structure}, nil
		}, ^uint64(0), limit)
	})
}
