package osd

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The accepting OSD's side of the client operation envelopes
// (internal/osdrole "Client operation traffic at an accepting OSD"): MOSDOp
// as a stock librados client or OSD objecter writes it, and the
// MOSDOpReply and MWatchNotify an OSD writes back. Independently
// implemented from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MOSDOp.h,
// messages/MOSDOpReply.h, messages/MWatchNotify.h, osd/osd_types.h
// (osd_reqid_t, object_locator_t, request_redirect_t), include/rados.h
// (ceph_osd_op), common/tracer.h (jspan_context) and msg/Message.cc
// (encode_trace). LGPL-2.1 sources; no implementation copied.
//
// Nothing here interprets an operation: the ceph_osd_op union stays raw,
// each operation's input is the data-segment slice its payload_len names,
// and a reply's operation results and output are the consumer's.

// ErrRequestVersion refuses an MOSDOp header version that no pinned
// Tentacle encoder writes for the session's negotiated features.
var ErrRequestVersion = errors.New("ceph osd: MOSDOp version not written to this session")

// OperationUnionSize is the size of the ceph_osd_op union (include/rados.h):
// the extent arm, offset, length, truncate_size and truncate_seq, is the
// largest.
const OperationUnionSize = 28

// ReqID is osd_reqid_t (2/2): the requesting entity name (type and
// number), the client's TID and its incarnation.
type ReqID struct {
	NameType uint8
	NameNum  uint64
	TID      uint64
	Inc      int32
}

// RawOperation is one ceph_osd_op as received: the opcode, flags, the
// opcode-specific union bytes as written, and the operation's input, the
// data-segment bytes its payload_len names.
type RawOperation struct {
	Code    uint16
	Flags   uint32
	Union   [OperationUnionSize]byte
	Payload []byte
}

// ServerRequest is a received MOSDOp v9 or v8. Fields are as written by the
// peer; nothing is mapped, checked against an OSDMap or executed.
//
// PG and Shard are the spg_t the peer computed. On a session without
// SERVER_TENTACLE a stock OSD rewrites an erasure-coded shard other than 0
// (osd/OSD.cc ms_fast_dispatch, OSDMap::pgtemp_undo_primaryfirst) before
// using it; Shard is delivered unrewritten and the consumer applies that
// rule (internal/osdrole, "Feature contracts and advertisement").
//
// ReqID is the osd_reqid_t as written: a stock client leaves its name and
// TID empty, with the client incarnation, and the stock OSD substitutes
// the message source and the header TID (MOSDOp::get_reqid). OTEL is the jspan_context structure
// of v9 with its header, raw.
type ServerRequest struct {
	Version          uint16
	PG               PG
	Shard            int8
	Hash             uint32
	MapEpoch         uint32
	Flags            uint32
	ReqID            ReqID
	Trace            [3]uint64
	OTEL             []byte
	ClientInc        uint32
	MTimeSeconds     uint32
	MTimeNanoseconds uint32
	Locator          Locator
	Object           string
	Operations       []RawOperation
	SnapID, SnapSeq  uint64
	Snaps            []uint64
	RetryAttempt     int32
	Features         uint64
	RawFront         []byte
	RawData          []byte
}

// EffectiveReqID is the request identity a stock OSD uses
// (MOSDOp::get_reqid): the written osd_reqid_t when it names an entity or a
// TID, otherwise the message source (sourceType, sourceNum), the written
// incarnation (a stock MOSDOp carries client_inc there) and the header TID.
func (r ServerRequest) EffectiveReqID(sourceType uint8, sourceNum, headerTID uint64) ReqID {
	if r.ReqID.NameType != 0 || r.ReqID.NameNum != 0 || r.ReqID.TID != 0 {
		return r.ReqID
	}
	return ReqID{NameType: sourceType, NameNum: sourceNum, TID: headerTID, Inc: r.ReqID.Inc}
}

func decodeReqID(d *wire.Decoder) ReqID {
	v, body := d.Struct(2)
	id := ReqID{NameType: body.U8(), NameNum: body.U64(), TID: body.U64(), Inc: int32(body.U32())}
	if v != 2 {
		body.Fail(wire.ErrVersion)
	}
	d.Fail(body.Done())
	return id
}

func encodeReqID(e *wire.Encoder, id ReqID) {
	body := wire.Encoder{}
	body.U8(id.NameType)
	body.U64(id.NameNum)
	body.U64(id.TID)
	body.U32(uint32(id.Inc))
	e.Struct(2, 2, body.Data)
}

func decodeSPG(d *wire.Decoder) (PG, int8) {
	v, body := d.Struct(1)
	pg := decodePG(body)
	shard := int8(body.U8())
	if v != 1 {
		body.Fail(wire.ErrVersion)
	}
	if shard < -1 {
		body.Fail(message.ErrFrame)
	}
	d.Fail(body.Done())
	return pg, shard
}

// decodeOTEL reads jspan_context (common/tracer.h): a 1/1 structure whose
// body is is_valid and, when valid, the 16-byte trace ID, the 8-byte span
// ID and the trace flags. The structure is returned with its header.
func decodeOTEL(d *wire.Decoder, raw []byte) []byte {
	start := len(raw) - d.Remaining()
	v, body := d.Struct(1)
	valid := body.Bool()
	if valid {
		body.Raw(16 + 8 + 1)
	}
	if v != 1 {
		body.Fail(wire.ErrVersion)
	}
	d.Fail(body.Done())
	if d.Err() != nil {
		return nil
	}
	return bytes.Clone(raw[start : len(raw)-d.Remaining()])
}

// DecodeServerRequest reads a received MOSDOp of header version 9 or 8
// (compat 3). Which of them a session admits is the caller's: a pinned
// Tentacle encoder writes 9 to a session with the full SERVER_SQUID mask
// and 8 to one without it (MOSDOp::encode_payload); every older version
// is refused with ErrRequestVersion. The data segment must hold exactly the
// operations' payloads.
func DecodeServerRequest(m message.Message, limit uint32) (ServerRequest, error) {
	var r ServerRequest
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if _, err := boundedBytes(limit, messageHeaderSize, uint64(len(m.Front)), uint64(len(m.Middle)), uint64(len(m.Data))); err != nil {
		return r, err
	}
	if m.Type != ceph.OSDOpMessage || len(m.Middle) != 0 {
		return r, message.ErrFrame
	}
	if m.Version != 9 && m.Version != 8 {
		return r, fmt.Errorf("%w: %d/%d", ErrRequestVersion, m.Version, m.CompatVersion)
	}
	if m.CompatVersion != 3 {
		return r, wire.ErrVersion
	}
	r.Version = m.Version
	r.RawFront, r.RawData = bytes.Clone(m.Front), bytes.Clone(m.Data)
	d := wire.NewDecoderLimit(r.RawFront, limit)
	r.PG, r.Shard = decodeSPG(d)
	r.Hash = d.U32()
	r.MapEpoch = d.U32()
	r.Flags = d.U32()
	r.ReqID = decodeReqID(d)
	for i := range r.Trace {
		r.Trace[i] = d.U64()
	}
	if m.Version == 9 {
		r.OTEL = decodeOTEL(d, r.RawFront)
	}
	r.ClientInc = d.U32()
	r.MTimeSeconds, r.MTimeNanoseconds = d.U32(), d.U32()
	r.Locator = decodeLocator(d)
	r.Object = d.String()
	// The count is a u16; each operation's fixed part is checked against
	// the front before allocation. No smaller operation bound exists in
	// the pinned decoder.
	n := uint32(d.U16())
	if uint64(n)*opWireSize > uint64(d.Remaining()) {
		d.Fail(wire.ErrLimit)
		n = 0
	}
	r.Operations = make([]RawOperation, n)
	lengths := make([]uint32, n)
	for i := range r.Operations {
		op := &r.Operations[i]
		op.Code = d.U16()
		op.Flags = d.U32()
		copy(op.Union[:], d.Raw(OperationUnionSize))
		lengths[i] = d.U32()
	}
	r.SnapID, r.SnapSeq = d.U64(), d.U64()
	snaps := d.Count(8, limit/8)
	r.Snaps = make([]uint64, snaps)
	for i := range r.Snaps {
		r.Snaps[i] = d.U64()
	}
	r.RetryAttempt = int32(d.U32())
	r.Features = d.U64()
	if err := d.Done(); err != nil {
		return r, err
	}
	data := wire.NewDecoderLimit(r.RawData, limit)
	for i := range r.Operations {
		r.Operations[i].Payload = data.Raw(lengths[i])
	}
	if err := data.Done(); err != nil {
		return r, fmt.Errorf("ceph osd request operation data: %w", err)
	}
	return r, nil
}

// ReplyOperation is one operation of a reply: the ceph_osd_op as the reply
// carries it (a stock OSD returns the request's opcode, flags and union,
// with payload_len set to the output's length), its signed result and its
// output.
type ReplyOperation struct {
	Code   uint16
	Flags  uint32
	Union  [OperationUnionSize]byte
	Result int32
	Output []byte
}

// ServerReply is the content of an MOSDOpReply, every field the consumer's.
// Flags is the reply's flags (ACK, ONDISK and the request's other flags as
// the stock OSD copies them); Result the aggregate result; BadReplayVersion,
// ReplayVersion and UserVersion the versions the stock OSD reports;
// Redirect, when not nil, a request_redirect_t; Trace the blkin trace
// information, zero for none.
type ServerReply struct {
	Object           string
	PG               PG
	Flags            uint64
	Result           int32
	BadReplayVersion Version
	MapEpoch         uint32
	Operations       []ReplyOperation
	RetryAttempt     int32
	ReplayVersion    Version
	UserVersion      uint64
	Redirect         *Redirect
	Trace            [3]uint64
}

func encodeVersion(e *wire.Encoder, v Version) {
	e.U64(v.Version)
	e.U32(v.Epoch)
}

// Minimum encoded sizes of the repeated elements a server-side encoder
// writes, so a caller can bound an element count by its frame limit before
// it converts or copies the elements.
const (
	// ReplyOperationWireSize is one MOSDOpReply operation in the front: the
	// ceph_osd_op and its output length, then its return value.
	ReplyOperationWireSize = opWireSize + 4
	// NotifyReplyWireSize is one NOTIFY_COMPLETE reply without its data:
	// global ID, cookie and data length.
	NotifyReplyWireSize = 20
	// NotifyIdentityWireSize is one missed watcher: global ID and cookie.
	NotifyIdentityWireSize = 16
)

// messageHeaderSize is the Messenger message header the frame limit counts
// with the segments, as the repository's other bounded encoders do.
const messageHeaderSize = 41

// serverReplyFixedFront is the MOSDOpReply 8/2 front without the object
// name, the operations and the redirect: the object name's length, pg_t,
// flags, result, bad replay version, map epoch, operation count, retry
// attempt, replay version, user version, the redirect flag and the trace.
const serverReplyFixedFront = 4 + 17 + 8 + 4 + 12 + 4 + 4 + 4 + 12 + 8 + 1 + 24

// locatorWireSize is the encoded size of loc as encodeLocator writes it:
// the structure header and length, pool, preferred OSD, key, namespace and
// hash.
func locatorWireSize(loc Locator) uint64 {
	return 6 + 8 + 4 + 4 + uint64(len(loc.Key)) + 4 + uint64(len(loc.Namespace)) + 8
}

// redirectWireSize is the encoded size of r as encodeRedirect writes it,
// computed without building it.
func redirectWireSize(r Redirect) uint64 {
	return 6 + locatorWireSize(r.Locator) + 4 + uint64(len(r.Object)) + 4 + uint64(len(r.LegacyInstructions))
}

func encodeRedirect(e *wire.Encoder, r Redirect) {
	body := wire.Encoder{}
	encodeLocator(&body, r.Locator)
	body.String(r.Object)
	body.Bytes(r.LegacyInstructions)
	e.Struct(1, 1, body.Data)
}

// EncodeServerReply writes MOSDOpReply 8/2, the form a pinned Tentacle OSD
// writes to a session with NEW_OSDOPREPLY_ENCODING (bit 58) and PGID64
// (MOSDOpReply::encode_payload); the caller refuses a session without them.
// transaction is the request's header TID, which a stock Objecter uses to
// find the operation (Objecter::handle_osd_op_reply). The operations'
// output is the data segment, in operation order.
func EncodeServerReply(r ServerReply, transaction uint64, limit uint32) (message.Message, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if r.PG.Pool > math.MaxInt64 || len(r.Operations) > math.MaxUint16 || r.RetryAttempt < -1 {
		return message.Message{}, ErrRequest
	}
	var redirectSize uint64
	if r.Redirect != nil {
		if r.Redirect.Empty() || r.Redirect.Locator.Hash < -1 || r.Redirect.Locator.Hash >= 0 && r.Redirect.Locator.Key != "" {
			return message.Message{}, ErrRequest
		}
		redirectSize = redirectWireSize(*r.Redirect)
	}
	var output uint64
	for _, op := range r.Operations {
		output += uint64(len(op.Output))
	}
	// The whole message (the message header, the exact front and the data
	// segment) is counted against limit before any buffer is built.
	front, err := boundedBytes(limit, serverReplyFixedFront, uint64(len(r.Object)), uint64(len(r.Operations))*ReplyOperationWireSize, redirectSize)
	if err != nil {
		return message.Message{}, err
	}
	if _, err := boundedBytes(limit, messageHeaderSize, front, output); err != nil {
		return message.Message{}, err
	}
	var redirect wire.Encoder
	if r.Redirect != nil {
		redirect.Data = make([]byte, 0, redirectSize)
		encodeRedirect(&redirect, *r.Redirect)
	}
	e := wire.Encoder{Data: make([]byte, 0, front)}
	e.String(r.Object)
	encodePG(&e, r.PG)
	e.U64(r.Flags)
	e.U32(uint32(r.Result))
	encodeVersion(&e, r.BadReplayVersion)
	e.U32(r.MapEpoch)
	e.U32(uint32(len(r.Operations)))
	data := make([]byte, 0, output)
	for _, op := range r.Operations {
		e.U16(op.Code)
		e.U32(op.Flags)
		e.Raw(op.Union[:])
		e.U32(uint32(len(op.Output)))
		data = append(data, op.Output...)
	}
	e.U32(uint32(r.RetryAttempt))
	for _, op := range r.Operations {
		e.U32(uint32(op.Result))
	}
	encodeVersion(&e, r.ReplayVersion)
	e.U64(r.UserVersion)
	e.U8(boolByte(r.Redirect != nil))
	e.Raw(redirect.Data)
	for _, v := range r.Trace {
		e.U64(v)
	}
	return message.Message{Transaction: transaction, Type: ceph.OSDOpReplyMessage, Version: 8, CompatVersion: 2, Priority: 127, Front: e.Data, Data: data}, nil
}

// WatchNotifyEvent is the content of an MWatchNotify an OSD sends
// (osd/Watch.cc): Opcode NOTIFY (1) with the notifier's payload,
// NOTIFY_COMPLETE (2) with the result, the replies and the watchers that
// missed it, or DISCONNECT (3). Version is the object version the stock
// OSD passes, NotifierGlobalID the notifier's global ID.
type WatchNotifyEvent struct {
	Opcode           uint8
	Cookie           uint64
	Version          uint64
	NotifyID         uint64
	Payload          []byte
	ReturnCode       int32
	NotifierGlobalID uint64
	Replies          []NotifyReply
	Missed           []NotifyIdentity
}

// watchNotifyFixedFront is the MWatchNotify 3/1 front without the payload:
// version byte, opcode, cookie, object version, notify ID, payload length,
// return code and notifier global ID.
const watchNotifyFixedFront = 1 + 1 + 8 + 8 + 8 + 4 + 4 + 8

// EncodeWatchNotify writes MWatchNotify 3/1. A NOTIFY_COMPLETE's replies
// (ordered by global ID, then cookie, as the stock OSD's map keeps them)
// and missed watchers are its data segment (Notify::maybe_complete_notify);
// the other opcodes carry none.
func EncodeWatchNotify(n WatchNotifyEvent, limit uint32) (message.Message, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	var data wire.Encoder
	switch n.Opcode {
	case cephosd.WatchEventNotify, cephosd.WatchEventDisconnect:
		if len(n.Replies) != 0 || len(n.Missed) != 0 {
			return message.Message{}, cephosd.ErrOperation
		}
	case cephosd.WatchEventComplete:
		if len(n.Payload) != 0 || len(n.Replies) > 65536 || len(n.Missed) > 65536 {
			return message.Message{}, cephosd.ErrOperation
		}
		data.U32(uint32(len(n.Replies)))
		for i, r := range n.Replies {
			if i > 0 {
				p := n.Replies[i-1]
				if r.GlobalID < p.GlobalID || r.GlobalID == p.GlobalID && r.Cookie <= p.Cookie {
					return message.Message{}, cephosd.ErrOperation
				}
			}
			if _, err := boundedBytes(limit, uint64(len(data.Data)), NotifyReplyWireSize, uint64(len(r.Data))); err != nil {
				return message.Message{}, err
			}
			data.U64(r.GlobalID)
			data.U64(r.Cookie)
			data.Bytes(r.Data)
		}
		if _, err := boundedBytes(limit, uint64(len(data.Data)), 4, NotifyIdentityWireSize*uint64(len(n.Missed))); err != nil {
			return message.Message{}, err
		}
		data.U32(uint32(len(n.Missed)))
		for _, m := range n.Missed {
			data.U64(m.GlobalID)
			data.U64(m.Cookie)
		}
	default:
		return message.Message{}, cephosd.ErrOperation
	}
	if _, err := boundedBytes(limit, messageHeaderSize+watchNotifyFixedFront, uint64(len(n.Payload)), uint64(len(data.Data))); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U8(1)
	e.U8(n.Opcode)
	e.U64(n.Cookie)
	e.U64(n.Version)
	e.U64(n.NotifyID)
	e.Bytes(n.Payload)
	e.U32(uint32(n.ReturnCode))
	e.U64(n.NotifierGlobalID)
	return message.Message{Type: ceph.WatchNotifyMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data, Data: data.Data}, nil
}
