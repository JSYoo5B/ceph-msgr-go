package mon

import (
	"testing"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestBoundedEncodersCountTheMessageHeader(t *testing.T) {
	prototest.CheckFrameLimit(t, "MMonSubscribe", func(limit uint32) (message.Message, error) {
		return SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap", Start: 5}}, "host", limit)
	})
}
