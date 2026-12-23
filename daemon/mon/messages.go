package mon

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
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
// internal/proto/mon, internal/proto/osd, internal/proto/mgr,
// internal/proto/maps or internal/proto/mds.
//
// Every decoder admits exactly the header version and compat a
// pinned Tentacle encoder of that message writes for the session's
// negotiated features (MForward 4/4, MMonSubscribe 3/1, ...). An older
// version inside the compat range is refused with ceph.ErrMonMessageVersion even
// where the native decoder would admit it; a compat above the head, a
// truncated or trailing payload, or a segment the type does not carry is
// refused as malformed. Every encoder writes that version, and refuses with
// ceph.ErrMonMessageFeature a session whose features would make a pinned MON
// write another form (MOSDMap without PGID64, PGPOOL3 and OSDENC; MMDSMap
// without PGID64, MDSENC, MSG_ADDR2 and SERVER_NAUTILUS; MMonMap without
// MONENC and MSG_ADDR2, as is an MMonProbe carrying a MonMap; MMonJoin and
// MForward without SERVER_NAUTILUS).
//
// A message is bounded by MaxFrameSize, header included, before it
// is received; decoders bound every collection by the bytes left and a
// fixed entry cap, and nested messages (MForward, MRoute) are checked
// header, footer and segment by segment against the same limit. Encoders
// refuse, before anything is queued, a message whose frame would exceed
// MaxFrameSize.
//
// Content the library does not decode (monmap_bl, Paxos values,
// MMonSync chunks, election scoring and connection-tracker blobs, the
// nested message of MForward and MRoute, health_check_map_t, OSDMap,
// MDSMap, FSMap, MgrMap, ServiceMap and NVMeoF gateway maps, digests and
// the MGR report's PGMapDigest) is carried as the sender wrote it, and the
// consumer encodes what it supplies for the session's negotiated features
// (PeerIdentity.Features); the library never re-encodes it.
//
// The library never answers: probe replies, election acks, Paxos
// accepts, lease acks, sync chunks, MRoute replies, MAuthReply, map pushes,
// subscription acknowledgements and every command result are consumer
// calls of Peer.SendMessage. No dispatch guard (caps, epoch sanitizing,
// synchronizing state, stray-message dropping) runs in the library; the
// consumer applies the guard from the message, its session's identity and
// generation.

// Errors of MON-role message codecs.
var (
	// ErrMessageType marks a delivered message whose type this role does
	// not decode, and refuses SendMessage of a value it does not encode.
	ErrMessageType = errors.New("ceph: not a MON-role message type")
)

// PingRequest is a received CEPH_MSG_PING request (empty payload).
type PingRequest struct{}

// GetMapRequest is a received CEPH_MSG_MON_GET_MAP (empty payload).
type GetMapRequest struct{}

// MgrBeacon is a received MMgrBeacon 11/8 with its Paxos version.
type MgrBeacon struct {
	PaxosVersion uint64
	Beacon       cephmaps.MgrBeacon
}

// RemoveSnaps is a received MRemoveSnaps 1/1 with its Paxos version. A
// MON pushes MRemoveSnaps to an OSD as an MDSRemoveSnaps value (Paxos
// version 0, as the pinned MON constructs it).
type RemoveSnaps struct {
	PaxosVersion uint64
	Snaps        cephmds.RemoveSnaps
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
type LogPush struct{ Batch cephmon.LogBatch }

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
	case cephmon.MonProbe:
		return monproto.EncodeMonProbe(m, features, limit)
	case cephmon.MonSync:
		return monproto.EncodeMonSync(m, limit)
	case cephmon.MonElection:
		return monproto.EncodeMonElection(m, limit)
	case cephmon.MonPing:
		return monproto.EncodeMonPing(m, limit)
	case cephmon.MonPaxos:
		return monproto.EncodeMonPaxos(m, limit)
	case cephmon.MonJoin:
		return monproto.EncodeMonJoin(m, features, limit)
	case cephmon.MonForward:
		return monproto.EncodeMonForward(m, features, limit)
	case cephmon.MonRoute:
		return monproto.EncodeMonRoute(m, limit)
	case cephmon.MonTimeCheck2:
		return monproto.EncodeMonTimeCheck2(m, limit)
	case cephmon.MonScrub:
		return monproto.EncodeMonScrub(m, limit)
	case cephmon.MonGlobalID:
		return monproto.EncodeMonGlobalID(m, limit)
	case cephmon.MonUsedPendingKeys:
		return monproto.EncodeMonUsedPendingKeys(m, limit)
	case cephmon.MonHealthChecks:
		return monproto.EncodeMonHealthChecks(m, limit)
	case cephmon.LogAck:
		return monproto.EncodeLogAck(m, limit)
	case cephmon.MonAuthReply:
		return monproto.EncodeMonAuthReply(m, limit)
	case PingReply:
		return monproto.EncodeMonPingReply(m.Payload, limit)
	case cephmon.MonSubscribeAck:
		return monproto.EncodeMonSubscribeAck(m, limit)
	case cephmon.MonCommandAck:
		return monproto.EncodeMonCommandAck(m, limit)
	case TellCommandReply:
		return monproto.EncodeMonCommandReply(m.Result, m.Status, m.Output, limit)
	case cephmon.StatfsReplyResult:
		return monproto.EncodeMonStatfsReply(m, limit)
	case cephmon.MonPoolOpReply:
		return monproto.EncodeMonPoolOpReply(m, limit)
	case cephmon.MonGetPoolStatsReply:
		return monproto.EncodeMonGetPoolStatsReply(m, limit)
	case LogPush:
		return monproto.EncodeMonLog(m.Batch, limit)
	case Config:
		return monproto.EncodeMonConfig(m.Config, limit)
	case cephmon.KVData:
		return monproto.EncodeKVData(m, limit)
	case GetVersionReply:
		return monproto.EncodeMonGetVersionReply(m.Handle, m.Version, m.OldestVersion, limit)
	case MapPush:
		return monproto.EncodeMonMap(m.MonMap, features, limit)
	case cephmaps.OSDMessage:
		return monproto.EncodeMonOSDMap(func(limit uint32) (message.Message, error) { return maps.EncodeOSDMessage(m, limit) }, features, limit)
	case cephmon.MonMDSMap:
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
	case cephosd.MonGetPurgedSnapsReply:
		return osdproto.EncodeMonGetPurgedSnapsReply(m, limit)
	case cephosd.OSDPGCreate2:
		return osdproto.EncodeOSDPGCreate2(m, limit)
	case cephosd.OSDMarkMeDown:
		return osdproto.EncodeOSDMarkMeDown(m, limit)
	case cephmds.Beacon:
		return mdsproto.EncodeBeacon(m, limit)
	case cephmds.RemoveSnaps:
		return mdsproto.EncodeRemoveSnaps(m, limit)
	}
	return message.Message{}, fmt.Errorf("%w: %T", ErrMessageType, v)
}

// Payload restricts outbound messages to the values the MON encoder supports.
type Payload interface {
	cephmon.MonProbe |
		cephmon.MonSync |
		cephmon.MonElection |
		cephmon.MonPing |
		cephmon.MonPaxos |
		cephmon.MonJoin |
		cephmon.MonForward |
		cephmon.MonRoute |
		cephmon.MonTimeCheck2 |
		cephmon.MonScrub |
		cephmon.MonGlobalID |
		cephmon.MonUsedPendingKeys |
		cephmon.MonHealthChecks |
		cephmon.LogAck |
		cephmon.MonAuthReply |
		PingReply |
		cephmon.MonSubscribeAck |
		cephmon.MonCommandAck |
		TellCommandReply |
		cephmon.StatfsReplyResult |
		cephmon.MonPoolOpReply |
		cephmon.MonGetPoolStatsReply |
		LogPush |
		Config |
		cephmon.KVData |
		GetVersionReply |
		MapPush |
		cephmaps.OSDMessage |
		cephmon.MonMDSMap |
		FSMap |
		MgrMap |
		ServiceMap |
		MgrDigest |
		NVMeofGwMap |
		cephosd.MonGetPurgedSnapsReply |
		cephosd.OSDPGCreate2 |
		cephosd.OSDMarkMeDown |
		cephmds.Beacon |
		cephmds.RemoveSnaps
}

// Outbound holds a message and its session and header correlation.
// Use NewOutbound to supply the payload. A zero value has no message.
type Outbound struct {
	Generation  uint64
	Transaction uint64
	value       any
}

// NewOutbound retains value until SendMessage finishes encoding it.
// Set Generation to the peer generation and Transaction to the request TID
// for a correlated reply or zero for unsolicited traffic.
func NewOutbound[T Payload](value T) Outbound { return Outbound{value: value} }

// SendMessage encodes the typed value for this session's features and queues
// it as Send does. Refusals before queuing wrap messenger.ErrNotSent and
// ErrMessageType for an absent payload, messenger.ErrStaleGeneration for
// a stale generation or ceph.ErrMonMessageFeature for missing features.
func (p *Peer) SendMessage(ctx context.Context, out Outbound) (presence.Send, error) {
	generation, transaction, m := out.Generation, out.Transaction, out.value
	id := p.Identity()
	if generation != id.Generation {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, messenger.ErrStaleGeneration)
	}
	data, err := encodeMessage(m, id.Features, p.endpoint.options.MaxFrameSize)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, err)
	}
	return p.Send(ctx, generation, presence.OutboundMessage{Transaction: transaction, Type: data.Type, Priority: data.Priority,
		Version: data.Version, CompatVersion: data.CompatVersion, Front: data.Front, Middle: data.Middle, Data: data.Data})
}
