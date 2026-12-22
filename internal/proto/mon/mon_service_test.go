package mon

import (
	"errors"
	"testing"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestLargePoolStatsRespectFrameLimit(t *testing.T) {
	var stats wire.Encoder
	stats.U32(1)
	stats.String("pool")
	stats.Struct(7, 5, make([]byte, 17<<20))
	reply := cephmon.MonGetPoolStatsReply{PoolStats: stats.Data}
	if _, err := EncodeMonGetPoolStatsReply(reply, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("default limit", err)
	}
	if _, err := EncodeMonGetPoolStatsReply(reply, 64<<20); err != nil {
		t.Fatal(err)
	}
}
