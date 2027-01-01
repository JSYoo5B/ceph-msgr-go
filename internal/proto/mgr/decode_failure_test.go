package mgr

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
)

func TestFailedPeerDecode(t *testing.T) {
	prototest.CheckDecodeFailure(t, "MGR close", ceph.MgrCloseMessage, 1, 1, DecodeMgrDaemonClose)
	prototest.CheckDecodeFailure(t, "MGR open", ceph.MgrOpenMessage, 3, 1, DecodeMgrDaemonOpen)
	prototest.CheckDecodeFailure(t, "MGR update", ceph.MgrUpdateMessage, 2, 1, DecodeMgrDaemonUpdate)
	prototest.CheckDecodeFailure(t, "MGR report", ceph.MgrReportMessage, 9, 1, DecodeMgrDaemonReport)
	prototest.CheckDecodeFailure(t, "MMonMgrReport", ceph.MonMgrReportMessage, 3, 1, DecodeMonMgrReport)
	prototest.CheckDecodeFailure(t, "PG statistics", ceph.PGStatsMessage, 2, 1, DecodePGStats)
}
