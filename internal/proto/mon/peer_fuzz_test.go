package mon

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func FuzzPeerMessages(f *testing.F) {
	seeds := prototest.NativeMessages(f, "testdata/mon-service-native-provenance.json", "testdata/mon-session-native-provenance.json", "testdata/daemon-log-native-provenance.json")
	seeds = append(seeds, Ping(), GetMonMap())
	prototest.FuzzMessages(f, seeds, func(t *testing.T, m message.Message) {
		switch m.Type {
		case ceph.AuthReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeAuthReply, func(v AuthReply, limit uint32) (message.Message, error) {
				return EncodeMonAuthReply(cephmon.MonAuthReply{Protocol: v.Protocol, Result: v.Result, GlobalID: v.GlobalID, Payload: v.ResultBL, Message: v.Message}, limit)
			})
		case ceph.GetPoolStatsReplyMessage:
			if v, err := DecodeGetPoolStatsReply(m, cephmon.MonGetPoolStats{}, prototest.PeerLimit); err == nil {
				prototest.CheckSize(t, v, len(m.Front))
			}
		case ceph.KVDataMessage:
			prototest.CheckRoundTrip(t, m, DecodeKVData, EncodeKVData)
		case ceph.LogAckMessage:
			prototest.CheckRoundTrip(t, m, DecodeLogAck, EncodeLogAck)
		case ceph.AuthMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonAuth, func(v cephmon.MonAuth, limit uint32) (message.Message, error) {
				if v.Protocol != ceph.AuthMethodCephX {
					return message.Message{}, message.ErrFrame
				}
				return AuthMessageRequest(v.Payload, v.MonMapEpoch), nil
			})
		case ceph.MonCommandMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonCommandRequest, func(v cephmon.MonCommandRequest, limit uint32) (message.Message, error) {
				return command.MonCommand(v.FSID, v.Command, v.Input), nil
			})
		case ceph.MonElectionMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonElection, EncodeMonElection)
		case ceph.MonForwardMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonForward, func(v cephmon.MonForward, limit uint32) (message.Message, error) {
				return EncodeMonForward(v, ^uint64(0), limit)
			})
		case ceph.GetConfigMessage:
			prototest.CheckPeer(t, m, DecodeMonGetConfig)
		case ceph.MonGetMapMessage:
			if err := DecodeMonGetMap(m, prototest.PeerLimit); err == nil && len(m.Front) != 0 {
				t.Fatal("nonempty request")
			}
		case ceph.MonGetOSDMapMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGetOSDMap, func(v cephmon.MonGetOSDMap, limit uint32) (message.Message, error) {
				return GetOSDMaps(v.FullFirst, v.FullLast, v.IncrementalFirst, v.IncrementalLast), nil
			})
		case ceph.GetPoolStatsMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGetPoolStats, EncodeGetPoolStats)
		case ceph.MonGetVersionMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGetVersion, func(v cephmon.MonGetVersionRequest, limit uint32) (message.Message, error) {
				return MonGetVersion(v.Handle, v.What), nil
			})
		case ceph.MonGetVersionReplyMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGetVersionReply, func(v MonGetVersionReplyResult, limit uint32) (message.Message, error) {
				return EncodeMonGetVersionReply(v.Handle, v.Newest, v.Oldest, limit)
			})
		case ceph.MonGlobalIDMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonGlobalID, EncodeMonGlobalID)
		case ceph.MonHealthChecksMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonHealthChecks, EncodeMonHealthChecks)
		case ceph.MonJoinMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonJoin, func(v cephmon.MonJoin, limit uint32) (message.Message, error) {
				return EncodeMonJoin(v, ^uint64(0), limit)
			})
		case ceph.MDSLoadTargetsMessage:
			prototest.CheckPeer(t, m, DecodeMonLoadTargets)
		case ceph.LogMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonLog, EncodeMonLog)
		case ceph.MonPaxosMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonPaxos, EncodeMonPaxos)
		case ceph.MonPingMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonPing, EncodeMonPing)
		case ceph.PingMessage:
			if err := DecodeMonPingRequest(m, prototest.PeerLimit); err == nil && len(m.Front) != 0 {
				t.Fatal("nonempty request")
			}
		case ceph.PoolOpMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonPoolOp, func(v cephmon.MonPoolOp, limit uint32) (message.Message, error) {
				return PoolOp(v.FSID, v.Pool, v.Op, v.SnapID, v.Name), nil
			})
		case ceph.MonProbeMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonProbe, func(v cephmon.MonProbe, limit uint32) (message.Message, error) {
				return EncodeMonProbe(v, ^uint64(0), limit)
			})
		case ceph.MonRouteMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonRoute, EncodeMonRoute)
		case ceph.MonScrubMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonScrub, EncodeMonScrub)
		case ceph.StatfsMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonStatfs, func(v cephmon.MonStatfs, limit uint32) (message.Message, error) {
				return Statfs(v.FSID, v.DataPool), nil
			})
		case ceph.SubscribeMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonSubscribe, func(v cephmon.MonSubscribe, limit uint32) (message.Message, error) {
				items := make([]cephmon.SubscribeItem, len(v.Entries))
				for i, e := range v.Entries {
					items[i] = cephmon.SubscribeItem{What: e.Topic, Start: e.Start, Flags: e.Flags}
				}
				return SubscribeItems(items, v.Hostname, limit)
			})
		case ceph.MonSyncMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonSync, EncodeMonSync)
		case ceph.TellCommandMessage:
			prototest.CheckPeer(t, m, DecodeMonTellCommand)
		case ceph.MonTimeCheck2Message:
			prototest.CheckRoundTrip(t, m, DecodeMonTimeCheck2, EncodeMonTimeCheck2)
		case ceph.MonUsedPendingKeysMessage:
			prototest.CheckRoundTrip(t, m, DecodeMonUsedPendingKeys, EncodeMonUsedPendingKeys)
		case ceph.NVMeofGwBeaconMessage:
			prototest.CheckPeer(t, m, DecodeNVMeofGwBeacon)
		}
	})
}
