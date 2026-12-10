package osd

import (
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Replicated-backend messages (internal/osdrole part 2): MOSDRepOp and its
// reply, MOSDPGPCT and the log-missing update and its reply. Sources are
// named in osd_peering.go; the sending and receiving paths are
// ceph/ceph/blob/v20.2.4/src/osd/ReplicatedBackend.cc and
// ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc.

// Acknowledgement flags of MOSDRepOp.acks_wanted and MOSDRepOpReply.ack_type
// (include/rados.h). A stock primary asks for ACK and ONDISK
// (ReplicatedBackend::generate_subop) and advances its commit wait only on a
// reply with ONDISK (ReplicatedBackend::do_repop_reply), which a stock
// replica sends from its ObjectStore commit callback
// (ReplicatedBackend::repop_commit).
const (
	OSDFlagAck     uint8 = 0x1
	OSDFlagOnNVRAM uint8 = 0x2
	OSDFlagOnDisk  uint8 = 0x4
)

// OSDRepOp is MOSDRepOp 3/1; only version 3 is admitted, the only version
// MOSDRepOp::encode_payload writes and the minimum MOSDRepOp::finish_decode
// asserts. Three correlation values are separate fields: TID is the
// Messenger header TID, the replication TID the primary assigns and
// matches the reply by (ReplicatedBackend::do_repop_reply); ReqID is the
// originating client request; From is the primary's shard, which the reply's
// PG carries back (Reply).
//
// LogEntries is the content of logbl, the primary's encoded log entries,
// carried unchanged. PGStats is a complete pg_stat_t; NewTempObject and
// DiscardTempObject are complete hobject_t structures (an hobject_t() means
// none); HitSetHistory is a complete pg_hit_set_history_t or nil when absent.
//
// The ObjectStore::Transaction is the consumer's: Middle and Data are the
// message's middle and data segments unchanged. A stock primary whose
// transaction encoding yields a separate data buffer (the aligned Tentacle
// format, selected by SERVER_TENTACLE in the peers' common features) sends
// the transaction metadata in the middle and the bulk bytes in data;
// otherwise, and for a peer it does not send the operation to, the whole
// encoding in data with an empty middle (ReplicatedBackend::generate_subop).
// A stock replica decodes from the middle when it is not empty, else from
// data, passing data in both cases (ReplicatedBackend::do_repop). An empty
// middle therefore does not mean an absent or malformed transaction.
//
// The pinned encoder asserts SERVER_OCTOPUS of the session it encodes for
// (messages/MOSDRepOp.h) and writes version 3 regardless.
type OSDRepOp struct {
	TID                              uint64
	MapEpoch, MinEpoch               uint32
	Trace                            BlkinTrace
	ReqID                            OSDReqID
	PG                               SPGID
	Object                           HObject
	AcksWanted                       uint8
	Version                          EVersion
	LogEntries                       []byte
	PGStats                          []byte
	PGTrimTo                         EVersion
	NewTempObject, DiscardTempObject []byte
	From                             PGShard
	HitSetHistory                    []byte
	PGCommittedTo                    EVersion
	Middle, Data                     []byte
}

// OSDRepOpReply is MOSDRepOpReply 2/1; version 1, inside the compat range
// but never written by a pinned encoder, is refused. TID is the Messenger
// header TID of the MOSDRepOp it answers. A stock replica sends it at
// CEPH_MSG_PRIO_HIGH (ReplicatedBackend::repop_commit), which the encoder
// writes.
type OSDRepOpReply struct {
	TID                uint64
	MapEpoch, MinEpoch uint32
	Trace              BlkinTrace
	ReqID              OSDReqID
	PG                 SPGID
	AckType            uint8
	Result             int32
	LastCompleteOnDisk EVersion
	From               PGShard
}

// Reply builds the reply to op as the MOSDRepOpReply constructor does: the
// request ID and header TID copied from op, the PG built from op's pg_t and
// the requesting primary's shard (op.From.Shard, not op.PG.Shard), and the
// replying shard from. MinEpoch is op's minimum epoch, as
// ReplicatedBackend::repop_commit passes it. AckType, Result, MapEpoch and
// LastCompleteOnDisk are the consumer's: a stock replica replies
// OSDFlagOnDisk once its store committed the transaction.
func (op OSDRepOp) Reply(from PGShard, result int32, mapEpoch uint32, ackType uint8, lastCompleteOnDisk EVersion) OSDRepOpReply {
	return OSDRepOpReply{TID: op.TID, MapEpoch: mapEpoch, MinEpoch: op.MinEpoch, ReqID: op.ReqID,
		PG: SPGID{PG: op.PG.PG, Shard: op.From.Shard}, AckType: ackType, Result: result, LastCompleteOnDisk: lastCompleteOnDisk, From: from}
}

// OSDPGPCT is MOSDPGPCT 1/1: the primary's pg_committed_to.
type OSDPGPCT struct {
	MapEpoch, MinEpoch uint32
	PG                 SPGID
	PGCommittedTo      EVersion
}

// OSDPGUpdateLogMissing is MOSDPGUpdateLogMissing 3/1; versions 1 and 2 are
// refused. From is the sending primary's shard and RepTID the replication
// TID the reply returns. Entries are complete pg_log_entry_t structures in
// list order.
type OSDPGUpdateLogMissing struct {
	MapEpoch                uint32
	PG                      SPGID
	From                    int8
	RepTID                  uint64
	Entries                 [][]byte
	MinEpoch                uint32
	PGTrimTo, PGCommittedTo EVersion
}

// OSDPGUpdateLogMissingReply is MOSDPGUpdateLogMissingReply 3/1; versions 1
// and 2 are refused. A stock replica sends it at CEPH_MSG_PRIO_HIGH
// (PrimaryLogPG::do_update_log_missing), which the encoder writes.
type OSDPGUpdateLogMissingReply struct {
	MapEpoch           uint32
	PG                 SPGID
	From               int8
	RepTID             uint64
	MinEpoch           uint32
	LastCompleteOnDisk EVersion
}

// Reply builds the reply a stock replica sends
// (PrimaryLogPG::do_update_log_missing): the PG with the primary's shard,
// the request's map epoch, minimum epoch and replication TID, and the
// replying shard from.
func (u OSDPGUpdateLogMissing) Reply(from int8, lastCompleteOnDisk EVersion) OSDPGUpdateLogMissingReply {
	return OSDPGUpdateLogMissingReply{MapEpoch: u.MapEpoch, PG: SPGID{PG: u.PG.PG, Shard: u.From}, From: from, RepTID: u.RepTID,
		MinEpoch: u.MinEpoch, LastCompleteOnDisk: lastCompleteOnDisk}
}

var (
	repOpHeader             = osdPeerHeader{typ: ceph.OSDRepOpMessage, version: 3, compat: 1, middle: true, data: true}
	repOpReplyHeader        = osdPeerHeader{typ: ceph.OSDRepOpReplyMessage, version: 2, compat: 1}
	pgPCTHeader             = osdPeerHeader{typ: ceph.OSDPGPCTMessage, version: 1, compat: 1}
	updateLogMissingHeader  = osdPeerHeader{typ: ceph.OSDPGUpdateLogMissingMessage, version: 3, compat: 1}
	updateLogMissingReplyHd = osdPeerHeader{typ: ceph.OSDPGUpdateLogMissingReplyMessage, version: 3, compat: 1}
)

// EncodeOSDRepOp builds MOSDRepOp 3/1 with the header TID op.TID.
func EncodeOSDRepOp(op OSDRepOp, limit uint32) (message.Message, error) {
	if err := osdPeerBound(limit, hobjectWireSize(op.Object), len(op.LogEntries), len(op.PGStats), len(op.NewTempObject),
		len(op.DiscardTempObject), len(op.HitSetHistory), len(op.Middle), len(op.Data)); err != nil {
		return message.Message{}, err
	}
	if err := errors.Join(osdPeerRaw("pg_stats", op.PGStats, PGStatVersion), osdPeerRaw("new_temp_oid", op.NewTempObject, hobjectVersion),
		osdPeerRaw("discard_temp_oid", op.DiscardTempObject, hobjectVersion)); err != nil {
		return message.Message{}, err
	}
	if op.HitSetHistory != nil {
		if err := osdPeerRaw("updated_hit_set_history", op.HitSetHistory, hitSetHistoryVersion); err != nil {
			return message.Message{}, err
		}
	}
	e := wire.Encoder{}
	e.U32(op.MapEpoch)
	e.U32(op.MinEpoch)
	encodeTrace(&e, op.Trace)
	encodeOSDReqID(&e, op.ReqID)
	encodeSPGID(&e, op.PG)
	encodeHObject(&e, op.Object)
	e.U8(op.AcksWanted)
	encodeEVersion(&e, op.Version)
	e.Bytes(op.LogEntries)
	e.Raw(op.PGStats)
	encodeEVersion(&e, op.PGTrimTo)
	e.Raw(op.NewTempObject)
	e.Raw(op.DiscardTempObject)
	encodePGShard(&e, op.From)
	encodeBool(&e, op.HitSetHistory != nil)
	e.Raw(op.HitSetHistory)
	encodeEVersion(&e, op.PGCommittedTo)
	return osdPeerMessage(repOpHeader, osdPeerPriorityDefault, op.TID, &e, op.Middle, op.Data, limit)
}

// DecodeOSDRepOp reads MOSDRepOp 3/1 and refuses versions 1 and 2. Middle
// and Data alias the message's segments.
func DecodeOSDRepOp(m message.Message, limit uint32) (op OSDRepOp, err error) {
	defer codec.WrapDecode("replicated operation", &err)
	d, err := osdPeerDecoder(m, repOpHeader, limit)
	if err != nil {
		return op, err
	}
	op.TID = m.Transaction
	op.MapEpoch, op.MinEpoch = d.U32(), d.U32()
	op.Trace = decodeTrace(d)
	op.ReqID = decodeOSDReqID(d)
	op.PG = decodeExactSPGID(d)
	op.Object = decodeHObject(d)
	op.AcksWanted = d.U8()
	op.Version = DecodeEVersion(d)
	op.LogEntries = cloneRaw(d.Bytes())
	op.PGStats = codec.RawStructure(d, PGStatVersion)
	op.PGTrimTo = DecodeEVersion(d)
	op.NewTempObject = codec.RawStructure(d, hobjectVersion)
	op.DiscardTempObject = codec.RawStructure(d, hobjectVersion)
	op.From = decodeExactPGShard(d)
	if d.Bool() && d.Err() == nil {
		op.HitSetHistory = codec.RawStructure(d, hitSetHistoryVersion)
	}
	op.PGCommittedTo = DecodeEVersion(d)
	if err := d.Done(); err != nil {
		return OSDRepOp{}, err
	}
	op.Middle, op.Data = m.Middle, m.Data
	return op, nil
}

// EncodeOSDRepOpReply builds MOSDRepOpReply 2/1 with the header TID r.TID.
func EncodeOSDRepOpReply(r OSDRepOpReply, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(r.MapEpoch)
	e.U32(r.MinEpoch)
	encodeTrace(&e, r.Trace)
	encodeOSDReqID(&e, r.ReqID)
	encodeSPGID(&e, r.PG)
	e.U8(r.AckType)
	e.U32(uint32(r.Result))
	encodeEVersion(&e, r.LastCompleteOnDisk)
	encodePGShard(&e, r.From)
	return osdPeerMessage(repOpReplyHeader, osdPeerPriorityHigh, r.TID, &e, nil, nil, limit)
}

// DecodeOSDRepOpReply reads MOSDRepOpReply 2/1 and refuses version 1.
func DecodeOSDRepOpReply(m message.Message, limit uint32) (r OSDRepOpReply, err error) {
	defer codec.WrapDecode("replicated operation reply", &err)
	d, err := osdPeerDecoder(m, repOpReplyHeader, limit)
	if err != nil {
		return r, err
	}
	r.TID = m.Transaction
	r.MapEpoch, r.MinEpoch = d.U32(), d.U32()
	r.Trace = decodeTrace(d)
	r.ReqID = decodeOSDReqID(d)
	r.PG = decodeExactSPGID(d)
	r.AckType = d.U8()
	r.Result = int32(d.U32())
	r.LastCompleteOnDisk = DecodeEVersion(d)
	r.From = decodeExactPGShard(d)
	if err := d.Done(); err != nil {
		return OSDRepOpReply{}, err
	}
	return r, nil
}

// EncodeOSDPGPCT builds MOSDPGPCT 1/1.
func EncodeOSDPGPCT(p OSDPGPCT, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(p.MapEpoch)
	e.U32(p.MinEpoch)
	encodeSPGID(&e, p.PG)
	encodeEVersion(&e, p.PGCommittedTo)
	return osdPeerMessage(pgPCTHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGPCT reads MOSDPGPCT 1/1.
func DecodeOSDPGPCT(m message.Message, limit uint32) (p OSDPGPCT, err error) {
	defer codec.WrapDecode("PG committed-to update", &err)
	d, err := osdPeerDecoder(m, pgPCTHeader, limit)
	if err != nil {
		return p, err
	}
	p.MapEpoch, p.MinEpoch = d.U32(), d.U32()
	p.PG = decodeExactSPGID(d)
	p.PGCommittedTo = DecodeEVersion(d)
	if err := d.Done(); err != nil {
		return OSDPGPCT{}, err
	}
	return p, nil
}

// EncodeOSDPGUpdateLogMissing builds MOSDPGUpdateLogMissing 3/1.
func EncodeOSDPGUpdateLogMissing(u OSDPGUpdateLogMissing, limit uint32) (message.Message, error) {
	if len(u.Entries) > maxOSDPeerEntries {
		return message.Message{}, fmt.Errorf("%w: too many log entries", ErrOSDPeerContent)
	}
	sizes := make([]int, 0, len(u.Entries))
	for _, entry := range u.Entries {
		sizes = append(sizes, len(entry))
	}
	if err := osdPeerBound(limit, sizes...); err != nil {
		return message.Message{}, err
	}
	for _, entry := range u.Entries {
		if err := osdPeerRaw("a log entry", entry, pgLogEntryVersion); err != nil {
			return message.Message{}, err
		}
	}
	e := wire.Encoder{}
	e.U32(u.MapEpoch)
	encodeSPGID(&e, u.PG)
	e.U8(uint8(u.From))
	e.U64(u.RepTID)
	e.U32(uint32(len(u.Entries)))
	for _, entry := range u.Entries {
		e.Raw(entry)
	}
	e.U32(u.MinEpoch)
	encodeEVersion(&e, u.PGTrimTo)
	encodeEVersion(&e, u.PGCommittedTo)
	return osdPeerMessage(updateLogMissingHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGUpdateLogMissing reads MOSDPGUpdateLogMissing 3/1 and refuses
// versions 1 and 2.
func DecodeOSDPGUpdateLogMissing(m message.Message, limit uint32) (u OSDPGUpdateLogMissing, err error) {
	defer codec.WrapDecode("log-missing update", &err)
	d, err := osdPeerDecoder(m, updateLogMissingHeader, limit)
	if err != nil {
		return u, err
	}
	u.MapEpoch = d.U32()
	u.PG = decodeExactSPGID(d)
	u.From = int8(d.U8())
	u.RepTID = d.U64()
	n := d.Count(6, maxOSDPeerEntries)
	u.Entries = make([][]byte, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		u.Entries = append(u.Entries, codec.RawStructure(d, pgLogEntryVersion))
	}
	u.MinEpoch = d.U32()
	u.PGTrimTo, u.PGCommittedTo = DecodeEVersion(d), DecodeEVersion(d)
	if err := d.Done(); err != nil {
		return OSDPGUpdateLogMissing{}, err
	}
	return u, nil
}

// EncodeOSDPGUpdateLogMissingReply builds MOSDPGUpdateLogMissingReply 3/1.
func EncodeOSDPGUpdateLogMissingReply(r OSDPGUpdateLogMissingReply, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(r.MapEpoch)
	encodeSPGID(&e, r.PG)
	e.U8(uint8(r.From))
	e.U64(r.RepTID)
	e.U32(r.MinEpoch)
	encodeEVersion(&e, r.LastCompleteOnDisk)
	return osdPeerMessage(updateLogMissingReplyHd, osdPeerPriorityHigh, 0, &e, nil, nil, limit)
}

// DecodeOSDPGUpdateLogMissingReply reads MOSDPGUpdateLogMissingReply 3/1
// and refuses versions 1 and 2.
func DecodeOSDPGUpdateLogMissingReply(m message.Message, limit uint32) (r OSDPGUpdateLogMissingReply, err error) {
	defer codec.WrapDecode("log-missing update reply", &err)
	d, err := osdPeerDecoder(m, updateLogMissingReplyHd, limit)
	if err != nil {
		return r, err
	}
	r.MapEpoch = d.U32()
	r.PG = decodeExactSPGID(d)
	r.From = int8(d.U8())
	r.RepTID = d.U64()
	r.MinEpoch = d.U32()
	r.LastCompleteOnDisk = DecodeEVersion(d)
	if err := d.Done(); err != nil {
		return OSDPGUpdateLogMissingReply{}, err
	}
	return r, nil
}
