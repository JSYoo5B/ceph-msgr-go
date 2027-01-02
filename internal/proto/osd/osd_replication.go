package osd

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Replication and log updates can authorize a commit or trim. A new
// watermark in MOSDRepOp, for example, cannot be discarded by a replica
// that acknowledges the operation. Keep requests and replies exact.

// The replicated backend exchanges MOSDRepOp and its reply, MOSDPGPCT
// and the log-missing update and its reply. The send and receive paths are in
// ceph/ceph/blob/v20.2.4/src/osd/ReplicatedBackend.cc and
// ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc.

var (
	repOpHeader             = codec.Header{Type: ceph.OSDRepOpMessage, Version: 3, Compat: 1, Middle: true, Data: true}
	repOpReplyHeader        = codec.Header{Type: ceph.OSDRepOpReplyMessage, Version: 2, Compat: 1}
	pgPCTHeader             = codec.Header{Type: ceph.OSDPGPCTMessage, Version: 1, Compat: 1}
	updateLogMissingHeader  = codec.Header{Type: ceph.OSDPGUpdateLogMissingMessage, Version: 3, Compat: 1}
	updateLogMissingReplyHd = codec.Header{Type: ceph.OSDPGUpdateLogMissingReplyMessage, Version: 3, Compat: 1}
)

// EncodeOSDRepOp builds MOSDRepOp 3/1 with the header TID op.TID.
func EncodeOSDRepOp(op cephosd.OSDRepOp, limit uint32) (message.Message, error) {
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
func DecodeOSDRepOp(m message.Message, limit uint32) (op cephosd.OSDRepOp, err error) {
	defer codec.AbortDecode("MOSDRepOp", &op, &err)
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
		return cephosd.OSDRepOp{}, err
	}
	op.Middle, op.Data = m.Middle, m.Data
	return op, nil
}

// EncodeOSDRepOpReply builds MOSDRepOpReply 2/1 with the header TID r.TID.
func EncodeOSDRepOpReply(r cephosd.OSDRepOpReply, limit uint32) (message.Message, error) {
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
func DecodeOSDRepOpReply(m message.Message, limit uint32) (r cephosd.OSDRepOpReply, err error) {
	defer codec.AbortDecode("MOSDRepOpReply", &r, &err)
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
		return cephosd.OSDRepOpReply{}, err
	}
	return r, nil
}

// EncodeOSDPGPCT builds MOSDPGPCT 1/1.
func EncodeOSDPGPCT(p cephosd.OSDPGPCT, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(p.MapEpoch)
	e.U32(p.MinEpoch)
	encodeSPGID(&e, p.PG)
	encodeEVersion(&e, p.PGCommittedTo)
	return osdPeerMessage(pgPCTHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGPCT reads MOSDPGPCT 1/1.
func DecodeOSDPGPCT(m message.Message, limit uint32) (p cephosd.OSDPGPCT, err error) {
	defer codec.AbortDecode("MOSDPGPCT", &p, &err)
	d, err := osdPeerDecoder(m, pgPCTHeader, limit)
	if err != nil {
		return p, err
	}
	p.MapEpoch, p.MinEpoch = d.U32(), d.U32()
	p.PG = decodeExactSPGID(d)
	p.PGCommittedTo = DecodeEVersion(d)
	if err := d.Done(); err != nil {
		return cephosd.OSDPGPCT{}, err
	}
	return p, nil
}

// EncodeOSDPGUpdateLogMissing builds MOSDPGUpdateLogMissing 3/1.
func EncodeOSDPGUpdateLogMissing(u cephosd.OSDPGUpdateLogMissing, limit uint32) (message.Message, error) {
	if len(u.Entries) > maxOSDPeerEntries {
		return message.Message{}, fmt.Errorf("%w: too many log entries", cephosd.ErrOSDPeerContent)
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
func DecodeOSDPGUpdateLogMissing(m message.Message, limit uint32) (u cephosd.OSDPGUpdateLogMissing, err error) {
	defer codec.AbortDecode("MOSDPGUpdateLogMissing", &u, &err)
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
		return cephosd.OSDPGUpdateLogMissing{}, err
	}
	return u, nil
}

// EncodeOSDPGUpdateLogMissingReply builds MOSDPGUpdateLogMissingReply 3/1.
func EncodeOSDPGUpdateLogMissingReply(r cephosd.OSDPGUpdateLogMissingReply, limit uint32) (message.Message, error) {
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
func DecodeOSDPGUpdateLogMissingReply(m message.Message, limit uint32) (r cephosd.OSDPGUpdateLogMissingReply, err error) {
	defer codec.AbortDecode("MOSDPGUpdateLogMissingReply", &r, &err)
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
		return cephosd.OSDPGUpdateLogMissingReply{}, err
	}
	return r, nil
}
