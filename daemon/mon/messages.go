package mon

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	monproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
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
// version inside the compat range is refused with ErrMessageVersion even
// where the native decoder would admit it; a compat above the head, a
// truncated or trailing payload, or a segment the type does not carry is
// refused as malformed. Every encoder writes that version, and refuses with
// ErrMessageFeature a session whose features would make a pinned MON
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
// (PeerIdentity.Features); the library never re-encodes it.
//
// Ownership. The library never answers: probe replies, election acks, Paxos
// accepts, lease acks, sync chunks, MRoute replies, MAuthReply, map pushes,
// subscription acknowledgements and every command result are consumer
// calls of Peer.SendMessage. No dispatch guard (caps, epoch sanitizing,
// synchronizing state, stray-message dropping) runs in the library; the
// consumer applies the guard from the message, its session's identity and
// generation.

// Errors of MON-role message codecs.
var (
	// ErrMessageVersion refuses a header version other than the one a
	// pinned encoder writes for the session (an older version inside the
	// compat range included).
	ErrMessageVersion = codec.ErrMonMessageVersion
	// ErrMessageContent refuses content a pinned encoder cannot produce
	// (unsorted sets, keys out of order, inconsistent nested lengths).
	ErrMessageContent = codec.ErrMonMessageContent
	// ErrMessageFeature refuses an encoding the session's negotiated
	// features do not select.
	ErrMessageFeature = codec.ErrMonMessageFeature
	// ErrMessageType marks a delivered message whose type this role does
	// not decode, and refuses SendMessage of a value it does not encode.
	ErrMessageType = errors.New("ceph: not a MON-role message type")
)

// MON-to-MON messages (internal/proto/mon mon_quorum.go).
type (
	EntityInst        = monproto.EntityInst
	EntityName        = ceph.EntityName
	Probe             = monproto.MonProbe
	Sync              = monproto.MonSync
	Election          = monproto.MonElection
	Ping              = monproto.MonPing
	Paxos             = monproto.MonPaxos
	PaxosValue        = monproto.MonPaxosValue
	Join              = monproto.MonJoin
	NestedMessage     = monproto.MonNestedMessage
	Forward           = monproto.MonForward
	Route             = monproto.MonRoute
	TimeCheck2        = monproto.MonTimeCheck2
	TimeValue         = monproto.MonTimeValue
	Scrub             = monproto.MonScrub
	ScrubCRC          = monproto.MonScrubCRC
	ScrubKeys         = monproto.MonScrubKeys
	GlobalID          = monproto.MonGlobalID
	CryptoKey         = monproto.CryptoKey
	UsedPendingKey    = monproto.MonUsedPendingKey
	UsedPendingKeys   = monproto.MonUsedPendingKeys
	HealthChecks      = monproto.MonHealthChecks
	LogAck            = monproto.LogAck
	LogBatch          = monproto.LogBatch
	LogEntry          = monproto.LogEntry
	AuthRequest       = monproto.MonAuth
	AuthReply         = monproto.MonAuthReply
	GetOSDMap         = monproto.MonGetOSDMap
	SubscribeRequest  = monproto.MonSubscribe
	Subscription      = monproto.MonSubscription
	SubscribeAck      = monproto.MonSubscribeAck
	CommandRequest    = monproto.MonCommandRequest
	CommandAck        = monproto.MonCommandAck
	TellCommand       = command.MgrCommandRequest
	StatfsRequest     = monproto.MonStatfs
	StatfsReply       = monproto.StatfsReplyResult
	PoolOpRequest     = monproto.MonPoolOp
	PoolOpReply       = monproto.MonPoolOpReply
	GetPoolStats      = monproto.MonGetPoolStats
	GetPoolStatsReply = monproto.MonGetPoolStatsReply
	GetConfigRequest  = monproto.MonGetConfig
	GetVersion        = monproto.MonGetVersionRequest
	MDSMap            = monproto.MonMDSMap
	NVMeofGwBeacon    = monproto.NVMeofGwBeacon
	MgrReport         = mgr.MonMgrReport
	LoadTargets       = monproto.MonLoadTargets
	OSDMap            = maps.OSDMessage
	OSDMapBlob        = maps.OSDBlob
	MgrBeaconContent  = maps.MgrBeacon
	MgrBeaconCommand  = maps.MgrCommand
	MgrBeaconModule   = maps.ModuleInfo
	MgrBeaconClient   = maps.MgrClient
)

// PingRequest is a received CEPH_MSG_PING request (empty payload).
type PingRequest struct{}

// GetMapRequest is a received CEPH_MSG_MON_GET_MAP (empty payload).
type GetMapRequest struct{}

// MgrBeacon is a received MMgrBeacon 11/8 with its Paxos version.
type MgrBeacon struct {
	PaxosVersion uint64
	Beacon       MgrBeaconContent
}

// RemoveSnaps is a received MRemoveSnaps 1/1 with its Paxos version. A
// MON pushes MRemoveSnaps to an OSD as an MDSRemoveSnaps value (Paxos
// version 0, as the pinned MON constructs it).
type RemoveSnaps struct {
	PaxosVersion uint64
	Snaps        presence.MDSRemoveSnaps
}

// PingReply is the MPing reply 1/0 a MON writes: the payload the
// consumer answers with (CEPH_MSG_PING's answer, normally a JSON status).
type PingReply struct{ Payload []byte }

// TellCommandReply is MCommandReply 1/1 answering an MCommand: result
// code, status string and output (data segment).
type TellCommandReply struct {
	Result int32
	Status string
	Output []byte
}

// Config is MConfig 1/1: the configuration for the receiving daemon.
type Config struct{ Config map[string]string }

// GetVersionReply is MMonGetVersionReply 2/2.
type GetVersionReply struct{ Handle, Version, OldestVersion uint64 }

// MapPush is MMonMap 1/1 around the consumer's MonMap encoding.
type MapPush struct{ MonMap []byte }

// FSMap is MFSMap (User false) or MFSMapUser (User true) 1/1 around the
// consumer's FSMap or FSMapUser encoding.
type FSMap struct {
	User  bool
	Epoch uint32
	Map   []byte
}

// MgrMap is MMgrMap 1/1 around the consumer's MgrMap encoding.
type MgrMap struct{ Map []byte }

// ServiceMap is MServiceMap 1/1 around the consumer's ServiceMap
// encoding.
type ServiceMap struct{ Map []byte }

// MgrDigest is MMgrDigest 1/1: the MON status and health JSON.
type MgrDigest struct{ MonStatus, Health []byte }

// NVMeofGwMap is MNVMeofGwMap 1/1: the gateway map epoch and the
// consumer's encoding of the per-group gateway client states.
type NVMeofGwMap struct {
	Epoch uint32
	Map   []byte
}

// LogPush is MLog 1/1 sent by a MON (the log service's push to a
// subscriber).
type LogPush struct{ Batch LogBatch }

// decodeMessage decodes m for the MON role. A type the role does not
// decode is reported with ErrMessageType; the envelope stays usable.
func decodeMessage(m message.Message, limit uint32) (any, error) {
	switch m.Type {
	case ceph.MonProbeMessage:
		return monproto.DecodeMonProbe(m, limit)
	case ceph.MonSyncMessage:
		return monproto.DecodeMonSync(m, limit)
	case ceph.MonElectionMessage:
		return monproto.DecodeMonElection(m, limit)
	case ceph.MonPingMessage:
		return monproto.DecodeMonPing(m, limit)
	case ceph.MonPaxosMessage:
		return monproto.DecodeMonPaxos(m, limit)
	case ceph.MonJoinMessage:
		return monproto.DecodeMonJoin(m, limit)
	case ceph.MonForwardMessage:
		return monproto.DecodeMonForward(m, limit)
	case ceph.MonRouteMessage:
		return monproto.DecodeMonRoute(m, limit)
	case ceph.MonTimeCheck2Message:
		return monproto.DecodeMonTimeCheck2(m, limit)
	case ceph.MonScrubMessage:
		return monproto.DecodeMonScrub(m, limit)
	case ceph.MonGlobalIDMessage:
		return monproto.DecodeMonGlobalID(m, limit)
	case ceph.MonUsedPendingKeysMessage:
		return monproto.DecodeMonUsedPendingKeys(m, limit)
	case ceph.MonHealthChecksMessage:
		return monproto.DecodeMonHealthChecks(m, limit)
	case ceph.LogAckMessage:
		return monproto.DecodeLogAck(m, limit)
	case ceph.AuthMessage:
		return monproto.DecodeMonAuth(m, limit)
	case ceph.PingMessage:
		return PingRequest{}, monproto.DecodeMonPingRequest(m, limit)
	case ceph.MonGetMapMessage:
		return GetMapRequest{}, monproto.DecodeMonGetMap(m, limit)
	case ceph.MonGetOSDMapMessage:
		return monproto.DecodeMonGetOSDMap(m, limit)
	case ceph.SubscribeMessage:
		return monproto.DecodeMonSubscribe(m, limit)
	case ceph.MonCommandMessage:
		return monproto.DecodeMonCommandRequest(m, limit)
	case ceph.TellCommandMessage:
		return monproto.DecodeMonTellCommand(m, limit)
	case ceph.StatfsMessage:
		return monproto.DecodeMonStatfs(m, limit)
	case ceph.PoolOpMessage:
		return monproto.DecodeMonPoolOp(m, limit)
	case ceph.GetPoolStatsMessage:
		return monproto.DecodeMonGetPoolStats(m, limit)
	case ceph.LogMessage:
		return monproto.DecodeMonLog(m, limit)
	case ceph.GetConfigMessage:
		return monproto.DecodeMonGetConfig(m, limit)
	case ceph.MonGetVersionMessage:
		return monproto.DecodeMonGetVersion(m, limit)
	case ceph.NVMeofGwBeaconMessage:
		return monproto.DecodeNVMeofGwBeacon(m, limit)
	case ceph.MonMgrReportMessage:
		return mgr.DecodeMonMgrReport(m, limit)
	case ceph.MDSLoadTargetsMessage:
		return monproto.DecodeMonLoadTargets(m, limit)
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
		return RemoveSnaps{PaxosVersion: version, Snaps: snaps}, err
	case ceph.MDSBeaconMessage:
		return mdsproto.DecodeBeacon(m, limit)
	case ceph.MgrBeaconMessage:
		beacon, version, err := maps.DecodeMgrBeacon(m, limit)
		return MgrBeacon{PaxosVersion: version, Beacon: beacon}, err
	}
	return nil, ErrMessageType
}

// encodeMessage encodes v for a session with features.
func encodeMessage(v any, features uint64, limit uint32) (message.Message, error) {
	switch m := v.(type) {
	case Probe:
		return monproto.EncodeMonProbe(m, features, limit)
	case Sync:
		return monproto.EncodeMonSync(m, limit)
	case Election:
		return monproto.EncodeMonElection(m, limit)
	case Ping:
		return monproto.EncodeMonPing(m, limit)
	case Paxos:
		return monproto.EncodeMonPaxos(m, limit)
	case Join:
		return monproto.EncodeMonJoin(m, features, limit)
	case Forward:
		return monproto.EncodeMonForward(m, features, limit)
	case Route:
		return monproto.EncodeMonRoute(m, limit)
	case TimeCheck2:
		return monproto.EncodeMonTimeCheck2(m, limit)
	case Scrub:
		return monproto.EncodeMonScrub(m, limit)
	case GlobalID:
		return monproto.EncodeMonGlobalID(m, limit)
	case UsedPendingKeys:
		return monproto.EncodeMonUsedPendingKeys(m, limit)
	case HealthChecks:
		return monproto.EncodeMonHealthChecks(m, limit)
	case LogAck:
		return monproto.EncodeLogAck(m, limit)
	case AuthReply:
		return monproto.EncodeMonAuthReply(m, limit)
	case PingReply:
		return monproto.EncodeMonPingReply(m.Payload, limit)
	case SubscribeAck:
		return monproto.EncodeMonSubscribeAck(m, limit)
	case CommandAck:
		return monproto.EncodeMonCommandAck(m, limit)
	case TellCommandReply:
		return monproto.EncodeMonCommandReply(m.Result, m.Status, m.Output, limit)
	case StatfsReply:
		return monproto.EncodeMonStatfsReply(m, limit)
	case PoolOpReply:
		return monproto.EncodeMonPoolOpReply(m, limit)
	case GetPoolStatsReply:
		return monproto.EncodeMonGetPoolStatsReply(m, limit)
	case LogPush:
		return monproto.EncodeMonLog(m.Batch, limit)
	case Config:
		return monproto.EncodeMonConfig(m.Config, limit)
	case GetVersionReply:
		return monproto.EncodeMonGetVersionReply(m.Handle, m.Version, m.OldestVersion, limit)
	case MapPush:
		return monproto.EncodeMonMap(m.MonMap, features, limit)
	case OSDMap:
		return monproto.EncodeMonOSDMap(func(limit uint32) (message.Message, error) { return maps.EncodeOSDMessage(m, limit) }, features, limit)
	case MDSMap:
		return monproto.EncodeMonMDSMap(m, features, limit)
	case FSMap:
		return monproto.EncodeMonFSMap(m.User, m.Epoch, m.Map, limit)
	case MgrMap:
		return monproto.EncodeMonMapStructure(ceph.MgrMapMessage, m.Map, limit)
	case ServiceMap:
		return monproto.EncodeMonMapStructure(ceph.ServiceMapMessage, m.Map, limit)
	case MgrDigest:
		return mgr.EncodeMonMgrDigest(m.MonStatus, m.Health, limit)
	case NVMeofGwMap:
		return monproto.EncodeMonNVMeofGwMap(m.Epoch, m.Map, limit)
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
	return message.Message{}, fmt.Errorf("%w: %T", ErrMessageType, v)
}

// SendMessage encodes m, one of the MON-role message values above, for the
// negotiated features of the session of generation, and queues it as Send
// does. transaction is the header TID: the request's for a reply native
// code sends with it (MCommandReply, MMonCommandAck, MStatfsReply,
// MPoolOpReply, MGetPoolStatsReply, MAuthReply), zero otherwise. A value of
// another type is refused with ErrMessageType and an encoding the
// session's features do not select with ErrMessageFeature, both
// wrapped with messenger.ErrNotSent before anything is queued.
func (p *Peer) SendMessage(ctx context.Context, generation, transaction uint64, m any) (*Send, error) {
	id := p.Identity()
	if generation != id.Generation {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, presence.ErrStaleGeneration)
	}
	data, err := encodeMessage(m, id.Features, p.endpoint.options.MaxFrameSize)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, err)
	}
	return p.Send(ctx, generation, presence.OutboundMessage{Transaction: transaction, Type: data.Type, Priority: data.Priority,
		Version: data.Version, CompatVersion: data.CompatVersion, Front: data.Front, Middle: data.Middle, Data: data.Data})
}
