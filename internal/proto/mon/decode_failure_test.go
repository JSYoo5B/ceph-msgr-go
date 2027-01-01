package mon

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
)

func TestFailedPeerDecode(t *testing.T) {
	prototest.CheckDecodeFailure(t, "AuthReply", ceph.AuthReplyMessage, 1, 1, DecodeAuthReply)
	prototest.CheckDecodeFailure(t, "MKVData", ceph.KVDataMessage, 1, 1, DecodeKVData)
	prototest.CheckDecodeFailure(t, "MMonProbe", ceph.MonProbeMessage, 8, 5, DecodeMonProbe)
	prototest.CheckDecodeFailure(t, "MMonSync", ceph.MonSyncMessage, 2, 2, DecodeMonSync)
	prototest.CheckDecodeFailure(t, "MMonElection", ceph.MonElectionMessage, 9, 5, DecodeMonElection)
	prototest.CheckDecodeFailure(t, "MMonPing", ceph.MonPingMessage, 1, 1, DecodeMonPing)
	prototest.CheckDecodeFailure(t, "MMonPaxos", ceph.MonPaxosMessage, 4, 3, DecodeMonPaxos)
	prototest.CheckDecodeFailure(t, "MMonJoin", ceph.MonJoinMessage, 3, 2, DecodeMonJoin)
	prototest.CheckDecodeFailure(t, "MForward", ceph.MonForwardMessage, 4, 4, DecodeMonForward)
	prototest.CheckDecodeFailure(t, "MRoute", ceph.MonRouteMessage, 3, 3, DecodeMonRoute)
	prototest.CheckDecodeFailure(t, "MTimeCheck2", ceph.MonTimeCheck2Message, 1, 1, DecodeMonTimeCheck2)
	prototest.CheckDecodeFailure(t, "MMonScrub", ceph.MonScrubMessage, 2, 2, DecodeMonScrub)
	prototest.CheckDecodeFailure(t, "MMonGlobalID", ceph.MonGlobalIDMessage, 1, 1, DecodeMonGlobalID)
	prototest.CheckDecodeFailure(t, "MMonUsedPendingKeys", ceph.MonUsedPendingKeysMessage, 1, 1, DecodeMonUsedPendingKeys)
	prototest.CheckDecodeFailure(t, "MMonHealthChecks", ceph.MonHealthChecksMessage, 1, 1, DecodeMonHealthChecks)
	prototest.CheckDecodeFailure(t, "MLogAck", ceph.LogAckMessage, 1, 1, DecodeLogAck)
	prototest.CheckDecodeFailure(t, "MAuth", ceph.AuthMessage, 1, 1, DecodeMonAuth)
	prototest.CheckDecodeFailure(t, "MMonGetOSDMap", ceph.MonGetOSDMapMessage, 1, 1, DecodeMonGetOSDMap)
	prototest.CheckDecodeFailure(t, "MMonSubscribe", ceph.SubscribeMessage, 3, 1, DecodeMonSubscribe)
	prototest.CheckDecodeFailure(t, "MMonCommand", ceph.MonCommandMessage, 1, 1, DecodeMonCommandRequest)
	prototest.CheckDecodeFailure(t, "MStatfs", ceph.StatfsMessage, 2, 1, DecodeMonStatfs)
	prototest.CheckDecodeFailure(t, "MPoolOp", ceph.PoolOpMessage, 4, 2, DecodeMonPoolOp)
	prototest.CheckDecodeFailure(t, "MGetPoolStats", ceph.GetPoolStatsMessage, 1, 1, DecodeMonGetPoolStats)
	prototest.CheckDecodeFailure(t, "MGetConfig", ceph.GetConfigMessage, 1, 1, DecodeMonGetConfig)
	prototest.CheckDecodeFailure(t, "MMonGetVersion", ceph.MonGetVersionMessage, 1, 1, DecodeMonGetVersion)
	prototest.CheckDecodeFailure(t, "MNVMeofGwBeacon", ceph.NVMeofGwBeaconMessage, 2, 2, DecodeNVMeofGwBeacon)
	prototest.CheckDecodeFailure(t, "MMDSLoadTargets", ceph.MDSLoadTargetsMessage, 1, 1, DecodeMonLoadTargets)
	prototest.CheckDecodeFailure(t, "PoolOpReply", ceph.PoolOpReplyMessage, 1, 1, DecodePoolOpReply)
	prototest.CheckDecodeFailure(t, "StatfsReply", ceph.StatfsReplyMessage, 1, 1, DecodeStatfsReply)
}
