package mgr

import (
	"testing"

	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	prototest.CheckFrameLimit(t, "MMgrConfigure", func(limit uint32) (message.Message, error) {
		return EncodeMgrConfigure(cephmgr.MgrConfigureData{StatsPeriod: 5}, 0, limit)
	})
	prototest.CheckFrameLimit(t, "MMgrDigest", func(limit uint32) (message.Message, error) { return EncodeMonMgrDigest([]byte("{}"), nil, limit) })
}
