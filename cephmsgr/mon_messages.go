package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

// MON-role messages: the MON-to-MON quorum and synchronization messages
// and the client and daemon service messages of an accepting MON. Each
// type's fields, header version and refusals are stated beside its codec in
// internal/msgr (mon_quorum.go, mon_service.go, mon_service_osd.go,
// mon_service_mgr.go), internal/maps (mgr_beacon_decode.go,
// osd_message_encode.go) and internal/mds (daemon_control.go).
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
	ErrMonMessageVersion = msgr.ErrMonMessageVersion
	// ErrMonMessageContent refuses content a pinned encoder cannot produce
	// (unsorted sets, keys out of order, inconsistent nested lengths).
	ErrMonMessageContent = msgr.ErrMonMessageContent
	// ErrMonMessageFeature refuses an encoding the session's negotiated
	// features do not select.
	ErrMonMessageFeature = msgr.ErrMonMessageFeature
	// ErrMonMessageType marks a delivered message whose type this role does
	// not decode, and refuses SendMessage of a value it does not encode.
	ErrMonMessageType = errors.New("ceph: not a MON-role message type")
)

// MON-to-MON messages (internal/msgr mon_quorum.go).
type (
	MonEntityInst        = msgr.EntityInst
	MonEntityName        = msgr.EntityName
	MonProbe             = msgr.MonProbe
	MonSync              = msgr.MonSync
	MonElection          = msgr.MonElection
	MonPing              = msgr.MonPing
	MonPaxos             = msgr.MonPaxos
	MonPaxosValue        = msgr.MonPaxosValue
	MonJoin              = msgr.MonJoin
	MonNestedMessage     = msgr.MonNestedMessage
	MonForward           = msgr.MonForward
	MonRoute             = msgr.MonRoute
	MonTimeCheck2        = msgr.MonTimeCheck2
	MonTimeValue         = msgr.MonTimeValue
	MonScrub             = msgr.MonScrub
	MonScrubCRC          = msgr.MonScrubCRC
	MonScrubKeys         = msgr.MonScrubKeys
	MonGlobalID          = msgr.MonGlobalID
	MonCryptoKey         = msgr.CryptoKey
	MonUsedPendingKey    = msgr.MonUsedPendingKey
	MonUsedPendingKeys   = msgr.MonUsedPendingKeys
	MonHealthChecks      = msgr.MonHealthChecks
	MonLogAck            = msgr.LogAck
	MonLogBatch          = msgr.LogBatch
	MonLogEntry          = msgr.LogEntry
	MonAuthRequest       = msgr.MonAuth
	MonAuthReply         = msgr.MonAuthReply
	MonGetOSDMap         = msgr.MonGetOSDMap
	MonSubscribeRequest  = msgr.MonSubscribe
	MonSubscription      = msgr.MonSubscription
	MonSubscribeAck      = msgr.MonSubscribeAck
	MonCommandRequest    = msgr.MonCommandRequest
	MonCommandAck        = msgr.MonCommandAck
	MonTellCommand       = msgr.MgrCommandRequest
	MonStatfsRequest     = msgr.MonStatfs
	MonStatfsReply       = msgr.StatfsReplyResult
	MonPoolOpRequest     = msgr.MonPoolOp
	MonPoolOpReply       = msgr.MonPoolOpReply
	MonGetPoolStats      = msgr.MonGetPoolStats
	MonGetPoolStatsReply = msgr.MonGetPoolStatsReply
	MonGetConfigRequest  = msgr.MonGetConfig
	MonGetVersion        = msgr.MonGetVersionRequest
	MonMDSMap            = msgr.MonMDSMap
	MonNVMeofGwBeacon    = msgr.NVMeofGwBeacon
	MonMgrReport         = msgr.MonMgrReport
	MonLoadTargets       = msgr.MonLoadTargets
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
	Snaps        MDSRemoveSnaps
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
	case msgr.MonProbeMessage:
		return msgr.DecodeMonProbe(m, limit)
	case msgr.MonSyncMessage:
		return msgr.DecodeMonSync(m, limit)
	case msgr.MonElectionMessage:
		return msgr.DecodeMonElection(m, limit)
	case msgr.MonPingMessage:
		return msgr.DecodeMonPing(m, limit)
	case msgr.MonPaxosMessage:
		return msgr.DecodeMonPaxos(m, limit)
	case msgr.MonJoinMessage:
		return msgr.DecodeMonJoin(m, limit)
	case msgr.MonForwardMessage:
		return msgr.DecodeMonForward(m, limit)
	case msgr.MonRouteMessage:
		return msgr.DecodeMonRoute(m, limit)
	case msgr.MonTimeCheck2Message:
		return msgr.DecodeMonTimeCheck2(m, limit)
	case msgr.MonScrubMessage:
		return msgr.DecodeMonScrub(m, limit)
	case msgr.MonGlobalIDMessage:
		return msgr.DecodeMonGlobalID(m, limit)
	case msgr.MonUsedPendingKeysMessage:
		return msgr.DecodeMonUsedPendingKeys(m, limit)
	case msgr.MonHealthChecksMessage:
		return msgr.DecodeMonHealthChecks(m, limit)
	case msgr.LogAckMessage:
		return msgr.DecodeLogAck(m, limit)
	case msgr.AuthMessage:
		return msgr.DecodeMonAuth(m, limit)
	case msgr.PingMessage:
		return MonPingRequest{}, msgr.DecodeMonPingRequest(m, limit)
	case msgr.MonGetMapMessage:
		return MonGetMapRequest{}, msgr.DecodeMonGetMap(m, limit)
	case msgr.MonGetOSDMapMessage:
		return msgr.DecodeMonGetOSDMap(m, limit)
	case msgr.SubscribeMessage:
		return msgr.DecodeMonSubscribe(m, limit)
	case msgr.MonCommandMessage:
		return msgr.DecodeMonCommandRequest(m, limit)
	case msgr.TellCommandMessage:
		return msgr.DecodeMonTellCommand(m, limit)
	case msgr.StatfsMessage:
		return msgr.DecodeMonStatfs(m, limit)
	case msgr.PoolOpMessage:
		return msgr.DecodeMonPoolOp(m, limit)
	case msgr.GetPoolStatsMessage:
		return msgr.DecodeMonGetPoolStats(m, limit)
	case msgr.LogMessage:
		return msgr.DecodeMonLog(m, limit)
	case msgr.GetConfigMessage:
		return msgr.DecodeMonGetConfig(m, limit)
	case msgr.MonGetVersionMessage:
		return msgr.DecodeMonGetVersion(m, limit)
	case msgr.NVMeofGwBeaconMessage:
		return msgr.DecodeNVMeofGwBeacon(m, limit)
	case msgr.MonMgrReportMessage:
		return msgr.DecodeMonMgrReport(m, limit)
	case msgr.MDSLoadTargetsMessage:
		return msgr.DecodeMonLoadTargets(m, limit)
	case msgr.OSDBootMessage:
		return msgr.DecodeOSDBoot(m, limit)
	case msgr.OSDAliveMessage:
		return msgr.DecodeOSDAlive(m, limit)
	case msgr.OSDFailureMessage:
		return msgr.DecodeOSDFailure(m, limit)
	case msgr.OSDMarkMeDownMessage:
		return msgr.DecodeMonOSDMarkMeDown(m, limit)
	case msgr.OSDMarkMeDeadMessage:
		return msgr.DecodeOSDMarkMeDead(m, limit)
	case msgr.OSDFullMessage:
		return msgr.DecodeOSDFull(m, limit)
	case msgr.OSDBeaconMessage:
		return msgr.DecodeOSDBeacon(m, limit)
	case msgr.OSDPGTempMessage:
		return msgr.DecodeOSDPGTemp(m, limit)
	case msgr.OSDPGCreatedMessage:
		return msgr.DecodeOSDPGCreated(m, limit)
	case msgr.OSDPGReadyToMergeMessage:
		return msgr.DecodeOSDPGReadyToMerge(m, limit)
	case msgr.MonGetPurgedSnapsMessage:
		return msgr.DecodeMonGetPurgedSnaps(m, limit)
	case msgr.RemoveSnapsMessage:
		snaps, version, err := mds.DecodeRemoveSnaps(m, limit)
		return MonRemoveSnaps{PaxosVersion: version, Snaps: snaps}, err
	case mds.MDSBeaconMessage:
		return mds.DecodeBeacon(m, limit)
	case msgr.MgrBeaconMessage:
		beacon, version, err := maps.DecodeMgrBeacon(m, limit)
		return MonMgrBeacon{PaxosVersion: version, Beacon: beacon}, err
	}
	return nil, ErrMonMessageType
}

// encodeMonMessage encodes v for a session with features.
func encodeMonMessage(v any, features uint64, limit uint32) (message.Message, error) {
	switch m := v.(type) {
	case MonProbe:
		return msgr.EncodeMonProbe(m, features, limit)
	case MonSync:
		return msgr.EncodeMonSync(m, limit)
	case MonElection:
		return msgr.EncodeMonElection(m, limit)
	case MonPing:
		return msgr.EncodeMonPing(m, limit)
	case MonPaxos:
		return msgr.EncodeMonPaxos(m, limit)
	case MonJoin:
		return msgr.EncodeMonJoin(m, features, limit)
	case MonForward:
		return msgr.EncodeMonForward(m, features, limit)
	case MonRoute:
		return msgr.EncodeMonRoute(m, limit)
	case MonTimeCheck2:
		return msgr.EncodeMonTimeCheck2(m, limit)
	case MonScrub:
		return msgr.EncodeMonScrub(m, limit)
	case MonGlobalID:
		return msgr.EncodeMonGlobalID(m, limit)
	case MonUsedPendingKeys:
		return msgr.EncodeMonUsedPendingKeys(m, limit)
	case MonHealthChecks:
		return msgr.EncodeMonHealthChecks(m, limit)
	case MonLogAck:
		return msgr.EncodeLogAck(m, limit)
	case MonAuthReply:
		return msgr.EncodeMonAuthReply(m, limit)
	case MonPingReply:
		return msgr.EncodeMonPingReply(m.Payload, limit)
	case MonSubscribeAck:
		return msgr.EncodeMonSubscribeAck(m, limit)
	case MonCommandAck:
		return msgr.EncodeMonCommandAck(m, limit)
	case MonTellCommandReply:
		return msgr.EncodeMonCommandReply(m.Result, m.Status, m.Output, limit)
	case MonStatfsReply:
		return msgr.EncodeMonStatfsReply(m, limit)
	case MonPoolOpReply:
		return msgr.EncodeMonPoolOpReply(m, limit)
	case MonGetPoolStatsReply:
		return msgr.EncodeMonGetPoolStatsReply(m, limit)
	case MonLogPush:
		return msgr.EncodeMonLog(m.Batch, limit)
	case MonConfig:
		return msgr.EncodeMonConfig(m.Config, limit)
	case MonGetVersionReply:
		return msgr.EncodeMonGetVersionReply(m.Handle, m.Version, m.OldestVersion, limit)
	case MonMapPush:
		return msgr.EncodeMonMap(m.MonMap, features, limit)
	case MonOSDMap:
		return msgr.EncodeMonOSDMap(func(limit uint32) (message.Message, error) { return maps.EncodeOSDMessage(m, limit) }, features, limit)
	case MonMDSMap:
		return msgr.EncodeMonMDSMap(m, features, limit)
	case MonFSMap:
		return msgr.EncodeMonFSMap(m.User, m.Epoch, m.Map, limit)
	case MonMgrMap:
		return msgr.EncodeMonMapStructure(msgr.MgrMapMessage, m.Map, limit)
	case MonServiceMap:
		return msgr.EncodeMonMapStructure(msgr.ServiceMapMessage, m.Map, limit)
	case MonMgrDigest:
		return msgr.EncodeMonMgrDigest(m.MonStatus, m.Health, limit)
	case MonNVMeofGwMap:
		return msgr.EncodeMonNVMeofGwMap(m.Epoch, m.Map, limit)
	case MonGetPurgedSnapsReply:
		return msgr.EncodeMonGetPurgedSnapsReply(m, limit)
	case OSDPGCreate2:
		return msgr.EncodeOSDPGCreate2(m, limit)
	case OSDMarkMeDown:
		return msgr.EncodeOSDMarkMeDown(m, limit)
	case MDSBeacon:
		return mds.EncodeBeacon(m, limit)
	case MDSRemoveSnaps:
		return mds.EncodeRemoveSnaps(m, limit)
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
// wrapped with ErrNotSent before anything is queued.
func (p *MonPeer) SendMessage(ctx context.Context, generation, transaction uint64, m any) (*MonSend, error) {
	id := p.Identity()
	if generation != id.Generation {
		return nil, fmt.Errorf("%w: %w", ErrNotSent, ErrStaleGeneration)
	}
	data, err := encodeMonMessage(m, id.Features, p.endpoint.options.MaxFrameSize)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotSent, err)
	}
	return p.Send(ctx, generation, MonOutboundMessage{Transaction: transaction, Type: data.Type, Priority: data.Priority,
		Version: data.Version, CompatVersion: data.CompatVersion, Front: data.Front, Middle: data.Middle, Data: data.Data})
}
