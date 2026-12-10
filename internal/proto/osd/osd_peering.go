package osd

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// OSD peering and replication messages between OSDs on the cluster session
// (internal/osdrole part 2). Types are from
// ceph/ceph/blob/v20.2.4/src/msg/Message.h; layouts and header versions are
// the pinned message headers named on each type, and the nested structures
// are from ceph/ceph/blob/v20.2.4/src/osd/osd_types.h and osd_types.cc,
// ceph/ceph/blob/v20.2.4/src/osd/ECMsgTypes.cc and
// ceph/ceph/blob/v20.2.4/src/common/hobject.cc.
//
// Each encoder writes the header version that the pinned Tentacle encoder
// writes, which for every message of this file is its head version whatever
// the session's features; each decoder admits exactly that version and
// compat and refuses any other, even inside the compat range, with an error
// wrapping ErrOSDPeerVersion. MOSDRepOp is the case the contract names: head
// 3, compat 1, and the pinned MOSDRepOp::finish_decode asserts version 3, so
// versions 1 and 2 are refused.
//
// The library decodes the identity fields: PG and shard, epochs, request,
// operation and replication TIDs, versions, the sender and target shards and
// the leases. Nested state travels as complete raw structures (version,
// compat, u32 length and payload) whose header is checked against the pinned
// version and whose content is the consumer's; the library never re-encodes
// bytes it did not decode. Nested encodings that a pinned encoder selects by
// the session's features stay raw and are named on each type.
//
// Segments: every message is bounded as a whole (the 41-byte message
// header, front, middle and data) by the caller's limit. A decoder checks
// the received message before any field is allocated; an encoder counts the
// variable-length content before copying it and checks the built message
// exactly. A larger message is refused with wire.ErrLimit. MOSDRepOp carries the ObjectStore transaction
// in the middle and data segments, MOSDECSubOpWrite its transaction data and
// MOSDECSubOpReadReply its read buffers in the data segment; those segments
// are delivered unchanged and alias the received message. No pinned encoder
// writes a middle or data segment for the other messages, which refuse one
// with ErrFrame.
//
// Priority: each encoder writes the priority the pinned sender sets:
// CEPH_MSG_PRIO_HIGH (196) where the message constructor or the pinned
// sending code sets it (named on each type), otherwise 0, which
// AsyncConnection::send_message replaces with the messenger's default send
// priority, CEPH_MSG_PRIO_DEFAULT (127) for a stock OSD, so the encoders
// write 127. The pinned erasure-code backends send sub-operations at the
// client operation's priority; a consumer mirroring that sets
// message.Message.Priority itself. Decoders do not check the priority.
const (
	// OSDECSubOpWriteMessage is sent and received with header MOSDECSubOpWrite 2/1
	// (messages/MOSDECSubOpWrite.h).
	OSDECSubOpWriteMessage uint16 = 108

	// OSDECSubOpWriteReplyMessage is sent and received with header MOSDECSubOpWriteReply
	// 2/1 (messages/MOSDECSubOpWriteReply.h).
	OSDECSubOpWriteReplyMessage uint16 = 109

	// OSDECSubOpReadMessage is sent and received with header MOSDECSubOpRead 4/1
	// (messages/MOSDECSubOpRead.h).
	OSDECSubOpReadMessage uint16 = 110

	// OSDECSubOpReadReplyMessage is sent and received with header MOSDECSubOpReadReply
	// 2/1 (messages/MOSDECSubOpReadReply.h).
	OSDECSubOpReadReplyMessage uint16 = 111

	// OSDRepOpMessage is sent and received with header MOSDRepOp 3/1, only 3 admitted
	// (messages/MOSDRepOp.h).
	OSDRepOpMessage uint16 = 112

	// OSDRepOpReplyMessage is sent and received with header MOSDRepOpReply 2/1
	// (messages/MOSDRepOpReply.h).
	OSDRepOpReplyMessage uint16 = 113

	// OSDPGUpdateLogMissingMessage is sent and received with header
	// MOSDPGUpdateLogMissing 3/1 (messages/MOSDPGUpdateLogMissing.h).
	OSDPGUpdateLogMissingMessage uint16 = 114

	// OSDPGUpdateLogMissingReplyMessage is sent and received with header
	// MOSDPGUpdateLogMissingReply 3/1
	// (messages/MOSDPGUpdateLogMissingReply.h).
	OSDPGUpdateLogMissingReplyMessage uint16 = 115

	// OSDPGLogMessage is sent and received with header MOSDPGLog 6/6
	// (messages/MOSDPGLog.h).
	OSDPGLogMessage uint16 = 83

	// OSDPGRemoveMessage is sent and received with header MOSDPGRemove 3/3
	// (messages/MOSDPGRemove.h).
	OSDPGRemoveMessage uint16 = 84

	// OSDPGTrimMessage is sent and received with header MOSDPGTrim 2/2
	// (messages/MOSDPGTrim.h).
	OSDPGTrimMessage uint16 = 86

	// OSDPGNotify2Message is sent and received with header MOSDPGNotify2 1/1
	// (messages/MOSDPGNotify2.h).
	OSDPGNotify2Message uint16 = 130

	// OSDPGQuery2Message is sent and received with header MOSDPGQuery2 1/1
	// (messages/MOSDPGQuery2.h).
	OSDPGQuery2Message uint16 = 131

	// OSDPGInfo2Message is sent and received with header MOSDPGInfo2 1/1
	// (messages/MOSDPGInfo2.h).
	OSDPGInfo2Message uint16 = 132

	// OSDPGLeaseMessage is sent and received with header MOSDPGLease 1/1
	// (messages/MOSDPGLease.h).
	OSDPGLeaseMessage uint16 = 133

	// OSDPGLeaseAckMessage is sent and received with header MOSDPGLeaseAck 1/1
	// (messages/MOSDPGLeaseAck.h).
	OSDPGLeaseAckMessage uint16 = 134

	// OSDPGPCTMessage is sent and received with header MOSDPGPCT 1/1
	// (messages/MOSDPGPCT.h).
	OSDPGPCTMessage uint16 = 136
)

// Message priorities (msg/Messenger.h).
const (
	osdPeerPriorityDefault uint16 = 127
	osdPeerPriorityHigh    uint16 = 196
)

// Pinned versions of the raw nested structures this file carries
// (osd/osd_types.cc, common/hobject.cc). A raw structure is admitted when its
// compat is at most the pinned version, as a pinned DECODE_START admits it.
const (
	pgInfoVersion        = 34
	pgLogVersion         = 7
	pgMissingVersion     = 5
	pgLogEntryVersion    = 15
	hitSetHistoryVersion = 1
	hobjectVersion       = 4
)

// ErrOSDPeerVersion reports an OSD peering or replication message whose
// header version and compat are not the ones the pinned Tentacle encoder
// writes, including versions inside the message's compat range.
var ErrOSDPeerVersion = errors.New("ceph messenger: OSD peer message version not admitted")

// ErrOSDPeerContent reports consumer-supplied OSD peering or replication
// content that cannot be encoded as the pinned encoder would: a malformed raw
// structure, a structure version the pinned encoder does not write, or a
// message over the limit.
var ErrOSDPeerContent = errors.New("ceph messenger: invalid OSD peer message content")

const maxOSDPeerEntries = 1 << 20

// BlkinTrace is the blkin_trace_info a Messenger message carries
// (Message::encode_trace in msg/Message.cc): trace, span and parent span
// IDs. A message without a trace carries zeros, which is the zero value.
type BlkinTrace struct {
	TraceID, SpanID, ParentSpanID uint64
}

// OSDReqID is an osd_reqid_t (structure 2/2): the requesting entity name
// (type and number), its TID and its incarnation.
type OSDReqID struct {
	NameType uint8
	NameNum  int64
	TID      uint64
	Inc      int32
}

// HObject is an hobject_t (structure 4/3, common/hobject.cc): locator key,
// object name, snapshot, hash, the max marker, namespace and pool.
type HObject struct {
	Key, Name string
	Snap      uint64
	Hash      uint32
	Max       bool
	Namespace string
	Pool      int64
}

// PGLease is a pg_lease_t (structure 1/1): readable_until, readable_until_ub
// and interval, each a ceph::signedspan.
type PGLease struct {
	ReadableUntil, ReadableUntilUB, Interval Span
}

// PGLeaseAck is a pg_lease_ack_t (structure 1/1).
type PGLeaseAck struct {
	ReadableUntilUB Span
}

// PGNotify is a pg_notify_t (structure 4/2): the query and send epochs, the
// target and sender shards and the sender's PG feature claim
// (pg_feature_vec_t), carried unchanged. Info is a complete pg_info_t and
// PastIntervals a complete PastIntervals structure.
type PGNotify struct {
	QueryEpoch, EpochSent uint32
	Info                  []byte
	To, From              int8
	PastIntervals         []byte
	PGFeatures            uint64
}

// Query types of pg_query_t (osd/osd_types.h).
const (
	PGQueryInfo    int32 = 0
	PGQueryLog     int32 = 1
	PGQueryMissing int32 = 4
	PGQueryFullLog int32 = 5
)

// PGQuery is a pg_query_t (structure 3/3). Since is meaningful for a LOG
// query. History is a complete pg_history_t structure.
type PGQuery struct {
	Type      int32
	Since     EVersion
	History   []byte
	EpochSent uint32
	To, From  int8
}

// OSDPGNotify2 is MOSDPGNotify2 1/1, sent at CEPH_MSG_PRIO_HIGH by its
// constructor. Its map epoch is Notify.EpochSent and its minimum epoch
// Notify.QueryEpoch (MOSDPGNotify2::get_map_epoch, get_min_epoch).
type OSDPGNotify2 struct {
	PG     SPGID
	Notify PGNotify
}

// OSDPGQuery2 is MOSDPGQuery2 1/1, sent at CEPH_MSG_PRIO_HIGH by its
// constructor; its map and minimum epochs are Query.EpochSent.
type OSDPGQuery2 struct {
	PG    SPGID
	Query PGQuery
}

// OSDPGInfo2 is MOSDPGInfo2 1/1, sent at CEPH_MSG_PRIO_HIGH by its
// constructor. Info is a complete pg_info_t structure; Lease and LeaseAck are
// nil when absent.
type OSDPGInfo2 struct {
	PG                  SPGID
	EpochSent, MinEpoch uint32
	Info                []byte
	Lease               *PGLease
	LeaseAck            *PGLeaseAck
}

// OSDPGLog is MOSDPGLog 6/6, sent at CEPH_MSG_PRIO_HIGH by its constructor.
// Info (pg_info_t), Log (pg_log_t), Missing (pg_missing_t) and PastIntervals
// are complete raw structures. Missing is encoded for the session's features:
// its pg_missing_item entries select their form by SERVER_OCTOPUS
// (osd/osd_types.h pg_missing_item::encode), and the pinned encoder asserts
// SERVER_NAUTILUS of the session. The PG is the pg_t inside Info with the
// shard To (MOSDPGLog::get_spg); SPG reads it. Lease is nil when absent.
type OSDPGLog struct {
	Epoch, QueryEpoch  uint32
	Info, Log, Missing []byte
	PastIntervals      []byte
	To, From           int8
	Lease              *PGLease
}

// OSDPGTrim is MOSDPGTrim 2/2: trim the PG's log to TrimTo.
type OSDPGTrim struct {
	Epoch  uint32
	PG     SPGID
	TrimTo EVersion
}

// OSDPGLease is MOSDPGLease 1/1.
type OSDPGLease struct {
	Epoch uint32
	PG    SPGID
	Lease PGLease
}

// OSDPGLeaseAck is MOSDPGLeaseAck 1/1.
type OSDPGLeaseAck struct {
	Epoch    uint32
	PG       SPGID
	LeaseAck PGLeaseAck
}

// OSDPGRemove is MOSDPGRemove 3/3. PGs is a vector: order and repetition are
// the sender's.
type OSDPGRemove struct {
	Epoch uint32
	PGs   []SPGID
}

// osdPeerHeader is one message's admitted header and the segments its
// pinned encoder may write besides the front.
type osdPeerHeader struct {
	typ, version, compat uint16
	middle, data         bool
}

// osdPeerDecoder admits exactly one header version and compat, refuses a
// middle or data segment the pinned encoder never writes, and bounds the
// whole message (its segments and the 41-byte message header) by limit.
func osdPeerDecoder(m message.Message, h osdPeerHeader, limit uint32) (*wire.Decoder, error) {
	if m.Type != h.typ || (!h.middle && len(m.Middle) != 0) || (!h.data && len(m.Data) != 0) {
		return nil, message.ErrFrame
	}
	if m.Version != h.version || m.CompatVersion != h.compat {
		return nil, fmt.Errorf("%w: %w: header %d/%d, admitted %d/%d", ErrOSDPeerVersion, wire.ErrVersion, m.Version, m.CompatVersion, h.version, h.compat)
	}
	if osdPeerMessageHeader+uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)) > uint64(limit) {
		return nil, wire.ErrLimit
	}
	return wire.NewDecoderLimit(m.Front, limit), nil
}

// osdPeerMessageHeader is the Messenger message header that the frame
// limit counts with the segments, as the repository's other bounded codecs
// do.
const osdPeerMessageHeader = 41

// osdPeerBound refuses consumer content whose variable parts (raw
// structures, segments and strings) with the message header already exceed
// limit, before anything is copied. It is a lower bound: the fixed fields
// add at most a few hundred bytes, and osdPeerMessage checks the built
// message exactly, so no message over limit is returned.
func osdPeerBound(limit uint32, sizes ...int) error {
	total := uint64(osdPeerMessageHeader)
	for _, n := range sizes {
		total += uint64(n)
	}
	if total > uint64(limit) {
		return fmt.Errorf("%w: %w", ErrOSDPeerContent, wire.ErrLimit)
	}
	return nil
}

// osdPeerMessage refuses the built message unless its segments and the
// message header fit limit exactly.
func osdPeerMessage(h osdPeerHeader, priority uint16, tid uint64, e *wire.Encoder, middle, data []byte, limit uint32) (message.Message, error) {
	if err := osdPeerBound(limit, len(e.Data), len(middle), len(data)); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: h.typ, Version: h.version, CompatVersion: h.compat, Priority: priority, Transaction: tid, Front: e.Data, Middle: middle, Data: data}, nil
}

func osdPeerRaw(what string, b []byte, known uint8) error {
	if !codec.CheckRawStructure(b, known) {
		return fmt.Errorf("%w: %s is not one complete structure", ErrOSDPeerContent, what)
	}
	return nil
}

// exactStructure reads a structure whose header must be exactly the pinned
// version and compat and returns its payload decoder; exactEnd requires that
// payload to be consumed.
func exactStructure(d *wire.Decoder, version, compat uint8) *wire.Decoder {
	header := d.Raw(2)
	payload := d.Bytes()
	if d.Err() == nil && (header[0] != version || header[1] != compat) {
		d.Fail(fmt.Errorf("%w: structure %d/%d, pinned %d/%d", wire.ErrVersion, header[0], header[1], version, compat))
	}
	return wire.NewDecoderLimit(payload, uint32(len(payload)))
}

func exactEnd(d, payload *wire.Decoder) {
	if err := payload.Done(); err != nil {
		d.Fail(err)
	}
}

func encodeStructure(e *wire.Encoder, version, compat uint8, body func(*wire.Encoder)) {
	inner := wire.Encoder{}
	body(&inner)
	e.Struct(version, compat, inner.Data)
}

func decodeExactSPGID(d *wire.Decoder) SPGID {
	p := exactStructure(d, 1, 1)
	pg := SPGID{PG: DecodePGID(p), Shard: int8(p.U8())}
	exactEnd(d, p)
	return pg
}

func encodePGShard(e *wire.Encoder, s PGShard) {
	encodeStructure(e, 1, 1, func(e *wire.Encoder) { e.U32(uint32(s.OSD)); e.U8(uint8(s.Shard)) })
}

func decodeExactPGShard(d *wire.Decoder) PGShard {
	p := exactStructure(d, 1, 1)
	s := PGShard{OSD: int32(p.U32()), Shard: int8(p.U8())}
	exactEnd(d, p)
	return s
}

func encodeOSDReqID(e *wire.Encoder, r OSDReqID) {
	encodeStructure(e, 2, 2, func(e *wire.Encoder) {
		e.U8(r.NameType)
		e.U64(uint64(r.NameNum))
		e.U64(r.TID)
		e.U32(uint32(r.Inc))
	})
}

func decodeOSDReqID(d *wire.Decoder) OSDReqID {
	p := exactStructure(d, 2, 2)
	r := OSDReqID{NameType: p.U8(), NameNum: int64(p.U64()), TID: p.U64(), Inc: int32(p.U32())}
	exactEnd(d, p)
	return r
}

// hobjectWireSize is the encoded size of o as encodeHObject writes it,
// computed without building it: the structure header and length, key,
// name, snap, hash, max, namespace and pool.
func hobjectWireSize(o HObject) int {
	return 6 + 4 + len(o.Key) + 4 + len(o.Name) + 8 + 4 + 1 + 4 + len(o.Namespace) + 8
}

func encodeHObject(e *wire.Encoder, o HObject) {
	encodeStructure(e, 4, 3, func(e *wire.Encoder) {
		e.String(o.Key)
		e.String(o.Name)
		e.U64(o.Snap)
		e.U32(o.Hash)
		encodeBool(e, o.Max)
		e.String(o.Namespace)
		e.U64(uint64(o.Pool))
	})
}

func decodeHObject(d *wire.Decoder) HObject {
	p := exactStructure(d, 4, 3)
	o := HObject{Key: p.String(), Name: p.String(), Snap: p.U64(), Hash: p.U32(), Max: p.Bool(), Namespace: p.String(), Pool: int64(p.U64())}
	exactEnd(d, p)
	return o
}

func encodeTrace(e *wire.Encoder, t BlkinTrace) {
	e.U64(t.TraceID)
	e.U64(t.SpanID)
	e.U64(t.ParentSpanID)
}
func decodeTrace(d *wire.Decoder) BlkinTrace {
	return BlkinTrace{TraceID: d.U64(), SpanID: d.U64(), ParentSpanID: d.U64()}
}

func encodePGLease(e *wire.Encoder, l PGLease) {
	encodeStructure(e, 1, 1, func(e *wire.Encoder) {
		encodeSpan(e, l.ReadableUntil)
		encodeSpan(e, l.ReadableUntilUB)
		encodeSpan(e, l.Interval)
	})
}

func decodePGLease(d *wire.Decoder) PGLease {
	p := exactStructure(d, 1, 1)
	l := PGLease{ReadableUntil: decodeSpan(p), ReadableUntilUB: decodeSpan(p), Interval: decodeSpan(p)}
	exactEnd(d, p)
	return l
}

func encodePGLeaseAck(e *wire.Encoder, a PGLeaseAck) {
	encodeStructure(e, 1, 1, func(e *wire.Encoder) { encodeSpan(e, a.ReadableUntilUB) })
}

func decodePGLeaseAck(d *wire.Decoder) PGLeaseAck {
	p := exactStructure(d, 1, 1)
	a := PGLeaseAck{ReadableUntilUB: decodeSpan(p)}
	exactEnd(d, p)
	return a
}

func encodeOptionalLease(e *wire.Encoder, l *PGLease) {
	encodeBool(e, l != nil)
	if l != nil {
		encodePGLease(e, *l)
	}
}

func decodeOptionalLease(d *wire.Decoder) *PGLease {
	if !d.Bool() || d.Err() != nil {
		return nil
	}
	l := decodePGLease(d)
	return &l
}

// cloneRaw copies a raw part out of the received front, so a decoded value
// owns it.
func cloneRaw(b []byte) []byte {
	if b == nil {
		return nil
	}
	return bytes.Clone(b)
}

// PGInfoPG returns the pg_t at the start of a complete pg_info_t structure
// (pg_info_t::encode writes pgid.pgid first).
func PGInfoPG(info []byte) (PGID, error) {
	d := wire.NewDecoder(info)
	if !codec.CheckRawStructure(info, pgInfoVersion) {
		return PGID{}, fmt.Errorf("%w: info is not one pg_info_t structure", ErrOSDPeerContent)
	}
	_, p := d.Struct(pgInfoVersion)
	pg := DecodePGID(p)
	if err := p.Err(); err != nil {
		return PGID{}, fmt.Errorf("%w: %w", ErrOSDPeerContent, err)
	}
	return pg, nil
}

// SPG is the PG a stock receiver files the message under: the pg_t of Info
// with the shard To (MOSDPGLog::get_spg).
func (l OSDPGLog) SPG() (SPGID, error) {
	pg, err := PGInfoPG(l.Info)
	return SPGID{PG: pg, Shard: l.To}, err
}

func encodePGNotify(e *wire.Encoder, n PGNotify) {
	encodeStructure(e, 4, 2, func(e *wire.Encoder) {
		e.U32(n.QueryEpoch)
		e.U32(n.EpochSent)
		e.Raw(n.Info)
		e.U8(uint8(n.To))
		e.U8(uint8(n.From))
		e.Raw(n.PastIntervals)
		e.U64(n.PGFeatures)
	})
}

func decodePGNotify(d *wire.Decoder) PGNotify {
	p := exactStructure(d, 4, 2)
	n := PGNotify{QueryEpoch: p.U32(), EpochSent: p.U32(), Info: codec.RawStructure(p, pgInfoVersion), To: int8(p.U8()), From: int8(p.U8()),
		PastIntervals: codec.RawStructure(p, pastIntervalsVersion), PGFeatures: p.U64()}
	exactEnd(d, p)
	return n
}

func encodePGQuery(e *wire.Encoder, q PGQuery) {
	encodeStructure(e, 3, 3, func(e *wire.Encoder) {
		e.U32(uint32(q.Type))
		encodeEVersion(e, q.Since)
		e.Raw(q.History)
		e.U32(q.EpochSent)
		e.U8(uint8(q.To))
		e.U8(uint8(q.From))
	})
}

func decodePGQuery(d *wire.Decoder) PGQuery {
	p := exactStructure(d, 3, 3)
	q := PGQuery{Type: int32(p.U32()), Since: DecodeEVersion(p), History: codec.RawStructure(p, pgHistoryVersion), EpochSent: p.U32(), To: int8(p.U8()), From: int8(p.U8())}
	exactEnd(d, p)
	return q
}

var (
	pgNotify2Header = osdPeerHeader{typ: OSDPGNotify2Message, version: 1, compat: 1}
	pgQuery2Header  = osdPeerHeader{typ: OSDPGQuery2Message, version: 1, compat: 1}
	pgInfo2Header   = osdPeerHeader{typ: OSDPGInfo2Message, version: 1, compat: 1}
	pgLogHeader     = osdPeerHeader{typ: OSDPGLogMessage, version: 6, compat: 6}
	pgTrimHeader    = osdPeerHeader{typ: OSDPGTrimMessage, version: 2, compat: 2}
	pgLeaseHeader   = osdPeerHeader{typ: OSDPGLeaseMessage, version: 1, compat: 1}
	pgLeaseAckHdr   = osdPeerHeader{typ: OSDPGLeaseAckMessage, version: 1, compat: 1}
	pgRemoveHeader  = osdPeerHeader{typ: OSDPGRemoveMessage, version: 3, compat: 3}
)

// EncodeOSDPGNotify2 builds MOSDPGNotify2 1/1.
func EncodeOSDPGNotify2(n OSDPGNotify2, limit uint32) (message.Message, error) {
	if err := errors.Join(osdPeerBound(limit, len(n.Notify.Info), len(n.Notify.PastIntervals)),
		osdPeerRaw("info", n.Notify.Info, pgInfoVersion), osdPeerRaw("past_intervals", n.Notify.PastIntervals, pastIntervalsVersion)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSPGID(&e, n.PG)
	encodePGNotify(&e, n.Notify)
	return osdPeerMessage(pgNotify2Header, osdPeerPriorityHigh, 0, &e, nil, nil, limit)
}

// DecodeOSDPGNotify2 reads MOSDPGNotify2 1/1.
func DecodeOSDPGNotify2(m message.Message, limit uint32) (n OSDPGNotify2, err error) {
	defer codec.WrapDecode("PG notify", &err)
	d, err := osdPeerDecoder(m, pgNotify2Header, limit)
	if err != nil {
		return n, err
	}
	n.PG = decodeExactSPGID(d)
	n.Notify = decodePGNotify(d)
	if err := d.Done(); err != nil {
		return OSDPGNotify2{}, err
	}
	return n, nil
}

// EncodeOSDPGQuery2 builds MOSDPGQuery2 1/1.
func EncodeOSDPGQuery2(q OSDPGQuery2, limit uint32) (message.Message, error) {
	if err := errors.Join(osdPeerBound(limit, len(q.Query.History)), osdPeerRaw("history", q.Query.History, pgHistoryVersion)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSPGID(&e, q.PG)
	encodePGQuery(&e, q.Query)
	return osdPeerMessage(pgQuery2Header, osdPeerPriorityHigh, 0, &e, nil, nil, limit)
}

// DecodeOSDPGQuery2 reads MOSDPGQuery2 1/1.
func DecodeOSDPGQuery2(m message.Message, limit uint32) (q OSDPGQuery2, err error) {
	defer codec.WrapDecode("PG query", &err)
	d, err := osdPeerDecoder(m, pgQuery2Header, limit)
	if err != nil {
		return q, err
	}
	q.PG = decodeExactSPGID(d)
	q.Query = decodePGQuery(d)
	if err := d.Done(); err != nil {
		return OSDPGQuery2{}, err
	}
	return q, nil
}

// EncodeOSDPGInfo2 builds MOSDPGInfo2 1/1.
func EncodeOSDPGInfo2(i OSDPGInfo2, limit uint32) (message.Message, error) {
	if err := errors.Join(osdPeerBound(limit, len(i.Info)), osdPeerRaw("info", i.Info, pgInfoVersion)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSPGID(&e, i.PG)
	e.U32(i.EpochSent)
	e.U32(i.MinEpoch)
	e.Raw(i.Info)
	encodeOptionalLease(&e, i.Lease)
	encodeBool(&e, i.LeaseAck != nil)
	if i.LeaseAck != nil {
		encodePGLeaseAck(&e, *i.LeaseAck)
	}
	return osdPeerMessage(pgInfo2Header, osdPeerPriorityHigh, 0, &e, nil, nil, limit)
}

// DecodeOSDPGInfo2 reads MOSDPGInfo2 1/1.
func DecodeOSDPGInfo2(m message.Message, limit uint32) (i OSDPGInfo2, err error) {
	defer codec.WrapDecode("PG info", &err)
	d, err := osdPeerDecoder(m, pgInfo2Header, limit)
	if err != nil {
		return i, err
	}
	i.PG = decodeExactSPGID(d)
	i.EpochSent, i.MinEpoch = d.U32(), d.U32()
	i.Info = codec.RawStructure(d, pgInfoVersion)
	i.Lease = decodeOptionalLease(d)
	if d.Bool() && d.Err() == nil {
		ack := decodePGLeaseAck(d)
		i.LeaseAck = &ack
	}
	if err := d.Done(); err != nil {
		return OSDPGInfo2{}, err
	}
	return i, nil
}

// EncodeOSDPGLog builds MOSDPGLog 6/6.
func EncodeOSDPGLog(l OSDPGLog, limit uint32) (message.Message, error) {
	if err := errors.Join(osdPeerBound(limit, len(l.Info), len(l.Log), len(l.Missing), len(l.PastIntervals)),
		osdPeerRaw("info", l.Info, pgInfoVersion), osdPeerRaw("log", l.Log, pgLogVersion),
		osdPeerRaw("missing", l.Missing, pgMissingVersion), osdPeerRaw("past_intervals", l.PastIntervals, pastIntervalsVersion)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(l.Epoch)
	e.Raw(l.Info)
	e.Raw(l.Log)
	e.Raw(l.Missing)
	e.U32(l.QueryEpoch)
	e.Raw(l.PastIntervals)
	e.U8(uint8(l.To))
	e.U8(uint8(l.From))
	encodeOptionalLease(&e, l.Lease)
	return osdPeerMessage(pgLogHeader, osdPeerPriorityHigh, 0, &e, nil, nil, limit)
}

// DecodeOSDPGLog reads MOSDPGLog 6/6.
func DecodeOSDPGLog(m message.Message, limit uint32) (l OSDPGLog, err error) {
	defer codec.WrapDecode("PG log", &err)
	d, err := osdPeerDecoder(m, pgLogHeader, limit)
	if err != nil {
		return l, err
	}
	l.Epoch = d.U32()
	l.Info = codec.RawStructure(d, pgInfoVersion)
	l.Log = codec.RawStructure(d, pgLogVersion)
	l.Missing = codec.RawStructure(d, pgMissingVersion)
	l.QueryEpoch = d.U32()
	l.PastIntervals = codec.RawStructure(d, pastIntervalsVersion)
	l.To, l.From = int8(d.U8()), int8(d.U8())
	l.Lease = decodeOptionalLease(d)
	if err := d.Done(); err != nil {
		return OSDPGLog{}, err
	}
	return l, nil
}

// EncodeOSDPGTrim builds MOSDPGTrim 2/2: epoch, pg_t, trim_to, shard.
func EncodeOSDPGTrim(t OSDPGTrim, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(t.Epoch)
	EncodePGID(&e, t.PG.PG)
	encodeEVersion(&e, t.TrimTo)
	e.U8(uint8(t.PG.Shard))
	return osdPeerMessage(pgTrimHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGTrim reads MOSDPGTrim 2/2.
func DecodeOSDPGTrim(m message.Message, limit uint32) (t OSDPGTrim, err error) {
	defer codec.WrapDecode("PG trim", &err)
	d, err := osdPeerDecoder(m, pgTrimHeader, limit)
	if err != nil {
		return t, err
	}
	t.Epoch = d.U32()
	t.PG.PG = DecodePGID(d)
	t.TrimTo = DecodeEVersion(d)
	t.PG.Shard = int8(d.U8())
	if err := d.Done(); err != nil {
		return OSDPGTrim{}, err
	}
	return t, nil
}

// EncodeOSDPGLease builds MOSDPGLease 1/1.
func EncodeOSDPGLease(l OSDPGLease, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(l.Epoch)
	encodeSPGID(&e, l.PG)
	encodePGLease(&e, l.Lease)
	return osdPeerMessage(pgLeaseHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGLease reads MOSDPGLease 1/1.
func DecodeOSDPGLease(m message.Message, limit uint32) (l OSDPGLease, err error) {
	defer codec.WrapDecode("PG lease", &err)
	d, err := osdPeerDecoder(m, pgLeaseHeader, limit)
	if err != nil {
		return l, err
	}
	l.Epoch = d.U32()
	l.PG = decodeExactSPGID(d)
	l.Lease = decodePGLease(d)
	if err := d.Done(); err != nil {
		return OSDPGLease{}, err
	}
	return l, nil
}

// EncodeOSDPGLeaseAck builds MOSDPGLeaseAck 1/1.
func EncodeOSDPGLeaseAck(a OSDPGLeaseAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U32(a.Epoch)
	encodeSPGID(&e, a.PG)
	encodePGLeaseAck(&e, a.LeaseAck)
	return osdPeerMessage(pgLeaseAckHdr, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGLeaseAck reads MOSDPGLeaseAck 1/1.
func DecodeOSDPGLeaseAck(m message.Message, limit uint32) (a OSDPGLeaseAck, err error) {
	defer codec.WrapDecode("PG lease ack", &err)
	d, err := osdPeerDecoder(m, pgLeaseAckHdr, limit)
	if err != nil {
		return a, err
	}
	a.Epoch = d.U32()
	a.PG = decodeExactSPGID(d)
	a.LeaseAck = decodePGLeaseAck(d)
	if err := d.Done(); err != nil {
		return OSDPGLeaseAck{}, err
	}
	return a, nil
}

// EncodeOSDPGRemove builds MOSDPGRemove 3/3.
func EncodeOSDPGRemove(r OSDPGRemove, limit uint32) (message.Message, error) {
	if len(r.PGs) > maxOSDPeerEntries {
		return message.Message{}, fmt.Errorf("%w: too many PGs to remove", ErrOSDPeerContent)
	}
	if err := osdPeerBound(limit, 8+24*len(r.PGs)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(r.Epoch)
	e.U32(uint32(len(r.PGs)))
	for _, pg := range r.PGs {
		encodeSPGID(&e, pg)
	}
	return osdPeerMessage(pgRemoveHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDPGRemove reads MOSDPGRemove 3/3.
func DecodeOSDPGRemove(m message.Message, limit uint32) (r OSDPGRemove, err error) {
	defer codec.WrapDecode("PG remove", &err)
	d, err := osdPeerDecoder(m, pgRemoveHeader, limit)
	if err != nil {
		return r, err
	}
	r.Epoch = d.U32()
	n := d.Count(6+17+1, maxOSDPeerEntries)
	r.PGs = make([]SPGID, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		r.PGs = append(r.PGs, decodeExactSPGID(d))
	}
	if err := d.Done(); err != nil {
		return OSDPGRemove{}, err
	}
	return r, nil
}
