package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// MON-role messages: the MON-to-MON quorum and synchronization messages
// and the client and daemon service messages of an accepting MON. Each
// type's fields, header version and refusals are stated beside its codec in
// internal/proto (mon_quorum.go, mon_service.go, mon_service_osd.go,
// mon_service_mgr.go), internal/proto/maps (mgr_beacon_decode.go,
// osd_message_encode.go) and internal/proto/mds (daemon_control.go).
//
// Versions. Every decoder admits exactly the header version and compat a
// pinned Tentacle encoder of that message writes for the session's
// negotiated features (MForward 4/4, MMonSubscribe 3/1, ...). An older
// version inside the compat range is refused with ErrMonMessageVersion even
// where the native decoder would admit it; a compat above the head, a
// truncated or trailing payload, or a segment the type does not carry is
// refused as malformed. Every encoder writes that version, and refuses with
// ErrMonMessageFeature a session whose features would make a pinned MON
// write another form (MOSDMap without PGID64, PGPOOL3 and OSDENC; MMDSMap
// without PGID64, MDSENC, MSG_ADDR2 and SERVER_NAUTILUS; MMonMap without
// MONENC and MSG_ADDR2, as is an MMonProbe carrying a MonMap; MMonJoin and
// MForward without SERVER_NAUTILUS).
//
// Bounds. A message is bounded by MaxFrameSize, header included, before it
// is received; decoders bound every collection by the bytes left and a
// fixed entry cap, and nested messages (MForward, MRoute) are checked
// header, footer and segment by segment against the same limit. Encoders
// refuse, before anything is queued, a message whose frame would exceed
// MaxFrameSize.
//
// Raw bytes. Content the library does not decode (monmap_bl, Paxos values,
// MMonSync chunks, election scoring and connection-tracker blobs, the
// nested message of MForward and MRoute, health_check_map_t, OSDMap,
// MDSMap, FSMap, MgrMap, ServiceMap and NVMeoF gateway maps, digests and
// the MGR report's PGMapDigest) is carried as the sender wrote it, and the
// consumer encodes what it supplies for the session's negotiated features
// (MonPeerIdentity.Features); the library never re-encodes it.
//
// Ownership. The library never answers: probe replies, election acks, Paxos
// accepts, lease acks, sync chunks, MRoute replies, MAuthReply, map pushes,
// subscription acknowledgements and every command result are consumer
// calls of MonPeer.SendMessage. No dispatch guard (caps, epoch sanitizing,
// synchronizing state, stray-message dropping) runs in the library; the
// consumer applies the guard from the message, its session's identity and
// generation.

// Errors of MON-role message codecs.
var (
	// ErrMonMessageVersion refuses a header version other than the one a
	// pinned encoder writes for the session (an older version inside the
	// compat range included).
	ErrMonMessageVersion = codec.ErrMonMessageVersion
	// ErrMonMessageContent refuses content a pinned encoder cannot produce
	// (unsorted sets, keys out of order, inconsistent nested lengths).
	ErrMonMessageContent = codec.ErrMonMessageContent
	// ErrMonMessageFeature refuses an encoding the session's negotiated
	// features do not select.
	ErrMonMessageFeature = codec.ErrMonMessageFeature
	// ErrMonMessageType marks a delivered message whose type this role does
	// not decode, and refuses SendMessage of a value it does not encode.
	ErrMonMessageType = errors.New("ceph: not a MON-role message type")
)

// MON-to-MON messages (internal/proto/mon mon_quorum.go).
type (
	MonEntityInst        = mon.EntityInst
	MonEntityName        = ceph.EntityName
	MonProbe             = mon.MonProbe
	MonSync              = mon.MonSync
	MonElection          = mon.MonElection
	MonPing              = mon.MonPing
	MonPaxos             = mon.MonPaxos
	MonPaxosValue        = mon.MonPaxosValue
	MonJoin              = mon.MonJoin
	MonNestedMessage     = mon.MonNestedMessage
	MonForward           = mon.MonForward
	MonRoute             = mon.MonRoute
	MonTimeCheck2        = mon.MonTimeCheck2
	MonTimeValue         = mon.MonTimeValue
	MonScrub             = mon.MonScrub
	MonScrubCRC          = mon.MonScrubCRC
	MonScrubKeys         = mon.MonScrubKeys
	MonGlobalID          = mon.MonGlobalID
	MonCryptoKey         = mon.CryptoKey
	MonUsedPendingKey    = mon.MonUsedPendingKey
	MonUsedPendingKeys   = mon.MonUsedPendingKeys
	MonHealthChecks      = mon.MonHealthChecks
	MonLogAck            = mon.LogAck
	MonLogBatch          = mon.LogBatch
	MonLogEntry          = mon.LogEntry
	MonAuthRequest       = mon.MonAuth
	MonAuthReply         = mon.MonAuthReply
	MonGetOSDMap         = mon.MonGetOSDMap
	MonSubscribeRequest  = mon.MonSubscribe
	MonSubscription      = mon.MonSubscription
	MonSubscribeAck      = mon.MonSubscribeAck
	MonCommandRequest    = mon.MonCommandRequest
	MonCommandAck        = mon.MonCommandAck
	MonTellCommand       = command.MgrCommandRequest
	MonStatfsRequest     = mon.MonStatfs
	MonStatfsReply       = mon.StatfsReplyResult
	MonPoolOpRequest     = mon.MonPoolOp
	MonPoolOpReply       = mon.MonPoolOpReply
	MonGetPoolStats      = mon.MonGetPoolStats
	MonGetPoolStatsReply = mon.MonGetPoolStatsReply
	MonGetConfigRequest  = mon.MonGetConfig
	MonGetVersion        = mon.MonGetVersionRequest
	MonMDSMap            = mon.MonMDSMap
	MonNVMeofGwBeacon    = mon.NVMeofGwBeacon
	MonMgrReport         = mgr.MonMgrReport
	MonLoadTargets       = mon.MonLoadTargets
	MonOSDMap            = maps.OSDMessage
	MonOSDMapBlob        = maps.OSDBlob
	MonMgrBeaconContent  = maps.MgrBeacon
	MonMgrBeaconCommand  = maps.MgrCommand
	MonMgrBeaconModule   = maps.ModuleInfo
	MonMgrBeaconClient   = maps.MgrClient
)

// MonPingRequest is a received CEPH_MSG_PING request (empty payload).
type MonPingRequest struct{}

// MonGetMapRequest is a received CEPH_MSG_MON_GET_MAP (empty payload).
type MonGetMapRequest struct{}

// MonMgrBeacon is a received MMgrBeacon 11/8 with its Paxos version.
type MonMgrBeacon struct {
	PaxosVersion uint64
	Beacon       MonMgrBeaconContent
}

// MonRemoveSnaps is a received MRemoveSnaps 1/1 with its Paxos version. A
// MON pushes MRemoveSnaps to an OSD as an MDSRemoveSnaps value (Paxos
// version 0, as the pinned MON constructs it).
type MonRemoveSnaps struct {
	PaxosVersion uint64
	Snaps        presence.MDSRemoveSnaps
}

// MonPingReply is the MPing reply 1/0 a MON writes: the payload the
// consumer answers with (CEPH_MSG_PING's answer, normally a JSON status).
type MonPingReply struct{ Payload []byte }

// MonTellCommandReply is MCommandReply 1/1 answering an MCommand: result
// code, status string and output (data segment).
type MonTellCommandReply struct {
	Result int32
	Status string
	Output []byte
}

// MonConfig is MConfig 1/1: the configuration for the receiving daemon.
type MonConfig struct{ Config map[string]string }

// MonGetVersionReply is MMonGetVersionReply 2/2.
type MonGetVersionReply struct{ Handle, Version, OldestVersion uint64 }

// MonMapPush is MMonMap 1/1 around the consumer's MonMap encoding.
type MonMapPush struct{ MonMap []byte }

// MonFSMap is MFSMap (User false) or MFSMapUser (User true) 1/1 around the
// consumer's FSMap or FSMapUser encoding.
type MonFSMap struct {
	User  bool
	Epoch uint32
	Map   []byte
}

// MonMgrMap is MMgrMap 1/1 around the consumer's MgrMap encoding.
type MonMgrMap struct{ Map []byte }

// MonServiceMap is MServiceMap 1/1 around the consumer's ServiceMap
// encoding.
type MonServiceMap struct{ Map []byte }

// MonMgrDigest is MMgrDigest 1/1: the MON status and health JSON.
type MonMgrDigest struct{ MonStatus, Health []byte }

// MonNVMeofGwMap is MNVMeofGwMap 1/1: the gateway map epoch and the
// consumer's encoding of the per-group gateway client states.
type MonNVMeofGwMap struct {
	Epoch uint32
	Map   []byte
}

// MonLogPush is MLog 1/1 sent by a MON (the log service's push to a
// subscriber).
type MonLogPush struct{ Batch MonLogBatch }

// decodeMonMessage decodes m for the MON role. A type the role does not
// decode is reported with ErrMonMessageType; the envelope stays usable.
func decodeMonMessage(m message.Message, limit uint32) (any, error) {
	switch m.Type {
	case ceph.MonProbeMessage:
		return mon.DecodeMonProbe(m, limit)
	case ceph.MonSyncMessage:
		return mon.DecodeMonSync(m, limit)
	case ceph.MonElectionMessage:
		return mon.DecodeMonElection(m, limit)
	case ceph.MonPingMessage:
		return mon.DecodeMonPing(m, limit)
	case ceph.MonPaxosMessage:
		return mon.DecodeMonPaxos(m, limit)
	case ceph.MonJoinMessage:
		return mon.DecodeMonJoin(m, limit)
	case ceph.MonForwardMessage:
		return mon.DecodeMonForward(m, limit)
	case ceph.MonRouteMessage:
		return mon.DecodeMonRoute(m, limit)
	case ceph.MonTimeCheck2Message:
		return mon.DecodeMonTimeCheck2(m, limit)
	case ceph.MonScrubMessage:
		return mon.DecodeMonScrub(m, limit)
	case ceph.MonGlobalIDMessage:
		return mon.DecodeMonGlobalID(m, limit)
	case ceph.MonUsedPendingKeysMessage:
		return mon.DecodeMonUsedPendingKeys(m, limit)
	case ceph.MonHealthChecksMessage:
		return mon.DecodeMonHealthChecks(m, limit)
	case ceph.LogAckMessage:
		return mon.DecodeLogAck(m, limit)
	case ceph.AuthMessage:
		return mon.DecodeMonAuth(m, limit)
	case ceph.PingMessage:
		return MonPingRequest{}, mon.DecodeMonPingRequest(m, limit)
	case ceph.MonGetMapMessage:
		return MonGetMapRequest{}, mon.DecodeMonGetMap(m, limit)
	case ceph.MonGetOSDMapMessage:
		return mon.DecodeMonGetOSDMap(m, limit)
	case ceph.SubscribeMessage:
		return mon.DecodeMonSubscribe(m, limit)
	case ceph.MonCommandMessage:
		return mon.DecodeMonCommandRequest(m, limit)
	case ceph.TellCommandMessage:
		return mon.DecodeMonTellCommand(m, limit)
	case ceph.StatfsMessage:
		return mon.DecodeMonStatfs(m, limit)
	case ceph.PoolOpMessage:
		return mon.DecodeMonPoolOp(m, limit)
	case ceph.GetPoolStatsMessage:
		return mon.DecodeMonGetPoolStats(m, limit)
	case ceph.LogMessage:
		return mon.DecodeMonLog(m, limit)
	case ceph.GetConfigMessage:
		return mon.DecodeMonGetConfig(m, limit)
	case ceph.MonGetVersionMessage:
		return mon.DecodeMonGetVersion(m, limit)
	case ceph.NVMeofGwBeaconMessage:
		return mon.DecodeNVMeofGwBeacon(m, limit)
	case ceph.MonMgrReportMessage:
		return mgr.DecodeMonMgrReport(m, limit)
	case ceph.MDSLoadTargetsMessage:
		return mon.DecodeMonLoadTargets(m, limit)
	case ceph.OSDBootMessage:
		return osdproto.DecodeOSDBoot(m, limit)
	case ceph.OSDAliveMessage:
		return osdproto.DecodeOSDAlive(m, limit)
	case ceph.OSDFailureMessage:
		return osdproto.DecodeOSDFailure(m, limit)
	case ceph.OSDMarkMeDownMessage:
		return osdproto.DecodeMonOSDMarkMeDown(m, limit)
	case ceph.OSDMarkMeDeadMessage:
		return osdproto.DecodeOSDMarkMeDead(m, limit)
	case ceph.OSDFullMessage:
		return osdproto.DecodeOSDFull(m, limit)
	case ceph.OSDBeaconMessage:
		return osdproto.DecodeOSDBeacon(m, limit)
	case ceph.OSDPGTempMessage:
		return osdproto.DecodeOSDPGTemp(m, limit)
	case ceph.OSDPGCreatedMessage:
		return osdproto.DecodeOSDPGCreated(m, limit)
	case ceph.OSDPGReadyToMergeMessage:
		return osdproto.DecodeOSDPGReadyToMerge(m, limit)
	case ceph.MonGetPurgedSnapsMessage:
		return osdproto.DecodeMonGetPurgedSnaps(m, limit)
	case ceph.RemoveSnapsMessage:
		snaps, version, err := mdsproto.DecodeRemoveSnaps(m, limit)
		return MonRemoveSnaps{PaxosVersion: version, Snaps: snaps}, err
	case ceph.MDSBeaconMessage:
		return mdsproto.DecodeBeacon(m, limit)
	case ceph.MgrBeaconMessage:
		beacon, version, err := maps.DecodeMgrBeacon(m, limit)
		return MonMgrBeacon{PaxosVersion: version, Beacon: beacon}, err
	}
	return nil, ErrMonMessageType
}

// encodeMonMessage encodes v for a session with features.
func encodeMonMessage(v any, features uint64, limit uint32) (message.Message, error) {
	switch m := v.(type) {
	case MonProbe:
		return mon.EncodeMonProbe(m, features, limit)
	case MonSync:
		return mon.EncodeMonSync(m, limit)
	case MonElection:
		return mon.EncodeMonElection(m, limit)
	case MonPing:
		return mon.EncodeMonPing(m, limit)
	case MonPaxos:
		return mon.EncodeMonPaxos(m, limit)
	case MonJoin:
		return mon.EncodeMonJoin(m, features, limit)
	case MonForward:
		return mon.EncodeMonForward(m, features, limit)
	case MonRoute:
		return mon.EncodeMonRoute(m, limit)
	case MonTimeCheck2:
		return mon.EncodeMonTimeCheck2(m, limit)
	case MonScrub:
		return mon.EncodeMonScrub(m, limit)
	case MonGlobalID:
		return mon.EncodeMonGlobalID(m, limit)
	case MonUsedPendingKeys:
		return mon.EncodeMonUsedPendingKeys(m, limit)
	case MonHealthChecks:
		return mon.EncodeMonHealthChecks(m, limit)
	case MonLogAck:
		return mon.EncodeLogAck(m, limit)
	case MonAuthReply:
		return mon.EncodeMonAuthReply(m, limit)
	case MonPingReply:
		return mon.EncodeMonPingReply(m.Payload, limit)
	case MonSubscribeAck:
		return mon.EncodeMonSubscribeAck(m, limit)
	case MonCommandAck:
		return mon.EncodeMonCommandAck(m, limit)
	case MonTellCommandReply:
		return mon.EncodeMonCommandReply(m.Result, m.Status, m.Output, limit)
	case MonStatfsReply:
		return mon.EncodeMonStatfsReply(m, limit)
	case MonPoolOpReply:
		return mon.EncodeMonPoolOpReply(m, limit)
	case MonGetPoolStatsReply:
		return mon.EncodeMonGetPoolStatsReply(m, limit)
	case MonLogPush:
		return mon.EncodeMonLog(m.Batch, limit)
	case MonConfig:
		return mon.EncodeMonConfig(m.Config, limit)
	case MonGetVersionReply:
		return mon.EncodeMonGetVersionReply(m.Handle, m.Version, m.OldestVersion, limit)
	case MonMapPush:
		return mon.EncodeMonMap(m.MonMap, features, limit)
	case MonOSDMap:
		return mon.EncodeMonOSDMap(func(limit uint32) (message.Message, error) { return maps.EncodeOSDMessage(m, limit) }, features, limit)
	case MonMDSMap:
		return mon.EncodeMonMDSMap(m, features, limit)
	case MonFSMap:
		return mon.EncodeMonFSMap(m.User, m.Epoch, m.Map, limit)
	case MonMgrMap:
		return mon.EncodeMonMapStructure(ceph.MgrMapMessage, m.Map, limit)
	case MonServiceMap:
		return mon.EncodeMonMapStructure(ceph.ServiceMapMessage, m.Map, limit)
	case MonMgrDigest:
		return mgr.EncodeMonMgrDigest(m.MonStatus, m.Health, limit)
	case MonNVMeofGwMap:
		return mon.EncodeMonNVMeofGwMap(m.Epoch, m.Map, limit)
	case presence.MonGetPurgedSnapsReply:
		return osdproto.EncodeMonGetPurgedSnapsReply(m, limit)
	case presence.OSDPGCreate2:
		return osdproto.EncodeOSDPGCreate2(m, limit)
	case presence.OSDMarkMeDown:
		return osdproto.EncodeOSDMarkMeDown(m, limit)
	case presence.MDSBeacon:
		return mdsproto.EncodeBeacon(m, limit)
	case presence.MDSRemoveSnaps:
		return mdsproto.EncodeRemoveSnaps(m, limit)
	}
	return message.Message{}, fmt.Errorf("%w: %T", ErrMonMessageType, v)
}

// SendMessage encodes m, one of the MON-role message values above, for the
// negotiated features of the session of generation, and queues it as Send
// does. transaction is the header TID: the request's for a reply native
// code sends with it (MCommandReply, MMonCommandAck, MStatfsReply,
// MPoolOpReply, MGetPoolStatsReply, MAuthReply), zero otherwise. A value of
// another type is refused with ErrMonMessageType and an encoding the
// session's features do not select with ErrMonMessageFeature, both
// wrapped with messenger.ErrNotSent before anything is queued.
func (p *MonPeer) SendMessage(ctx context.Context, generation, transaction uint64, m any) (*MonSend, error) {
	id := p.Identity()
	if generation != id.Generation {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, presence.ErrStaleGeneration)
	}
	data, err := encodeMonMessage(m, id.Features, p.endpoint.options.MaxFrameSize)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, err)
	}
	return p.Send(ctx, generation, presence.OutboundMessage{Transaction: transaction, Type: data.Type, Priority: data.Priority,
		Version: data.Version, CompatVersion: data.CompatVersion, Front: data.Front, Middle: data.Middle, Data: data.Data})
}
