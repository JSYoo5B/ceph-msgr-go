package osd

import (
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MOSDPing 5/4 (ceph/ceph/blob/v20.2.4/src/messages/MOSDPing.h): fsid,
// map_epoch, op, ping_stamp, a u32 padding length, up_from, mono_ping_stamp,
// mono_send_stamp, an optional delta_ub, then that many zero bytes. The pinned
// encoder always writes version 5 and pads to min_message_size counting only
// the 29 bytes before the padding length (OSDPingPadding); the decoder reads
// the version-5 fields and skips the padding. Version 4, which lacks the
// version-5 fields, is written by no pinned encoder and is refused.

// osdPingPrefix is the encoded size of the fields before the padding
// length: fsid (16), map_epoch (4), op (1) and ping_stamp (8).
const osdPingPrefix = 29

// SpanOf is the encoding a stock sender writes for d.
func SpanOf(d time.Duration) cephosd.Span {
	return cephosd.Span{Seconds: int32(d / time.Second), Nanoseconds: int32(d % time.Second)}
}

// OSDPingPadding is the padding a stock encoder writes for min_message_size
// (osd_heartbeat_min_size on a stock OSD).
func OSDPingPadding(minMessageSize uint32) uint32 {
	if minMessageSize > osdPingPrefix {
		return minMessageSize - osdPingPrefix
	}
	return 0
}

func encodeSpan(e *wire.Encoder, s cephosd.Span) {
	e.U32(uint32(s.Seconds))
	e.U32(uint32(s.Nanoseconds))
}
func decodeSpan(d *wire.Decoder) cephosd.Span {
	return cephosd.Span{Seconds: int32(d.U32()), Nanoseconds: int32(d.U32())}
}

// EncodeOSDPing builds MOSDPing 5/4. A message whose front, padding included,
// with the 41-byte message header exceeds limit is refused before any
// allocation of the padding.
func EncodeOSDPing(p cephosd.OSDPing, limit uint32) (message.Message, error) {
	limit = codec.Limit(limit)
	size := uint64(osdPingPrefix) + 4 + 4 + 8 + 8 + 1 + uint64(p.Padding)
	if p.DeltaUB != nil {
		size += 8
	}
	if message.HeaderSize+size > uint64(limit) {
		return message.Message{}, fmt.Errorf("%w: ping of %d bytes: %w", cephosd.ErrOSDControlContent, size, wire.ErrLimit)
	}
	e := wire.Encoder{Data: make([]byte, 0, size)}
	e.Raw(p.FSID[:])
	e.U32(p.MapEpoch)
	e.U8(p.Op)
	codec.EncodeUTime(&e, p.PingStamp)
	e.U32(p.Padding)
	e.U32(p.UpFrom)
	encodeSpan(&e, p.MonoPingStamp)
	encodeSpan(&e, p.MonoSendStamp)
	encodeBool(&e, p.DeltaUB != nil)
	if p.DeltaUB != nil {
		encodeSpan(&e, *p.DeltaUB)
	}
	e.Data = e.Data[:len(e.Data)+int(p.Padding)]
	return message.Message{Type: ceph.OSDPingMessage, Version: 5, CompatVersion: 4, Priority: 127, Front: e.Data}, nil
}

// DecodeOSDPing reads MOSDPing 5/4. The padding must be present in full and
// nothing may follow it. Keep the version exact because the final bytes
// are padding whose position the heartbeat measurement depends on.
func DecodeOSDPing(m message.Message, limit uint32) (p cephosd.OSDPing, err error) {
	defer codec.AbortDecode("MOSDPing", &p, &err)
	d, err := codec.ExactDecoder(m, codec.Header{Type: ceph.OSDPingMessage, Version: 5, Compat: 4}, limit)
	if err != nil {
		return p, err
	}
	copy(p.FSID[:], d.Raw(16))
	p.MapEpoch = d.U32()
	p.Op = d.U8()
	p.PingStamp = codec.DecodeUTime(d)
	p.Padding = d.U32()
	p.UpFrom = d.U32()
	p.MonoPingStamp, p.MonoSendStamp = decodeSpan(d), decodeSpan(d)
	if d.Bool() {
		delta := decodeSpan(d)
		p.DeltaUB = &delta
	}
	if d.Err() == nil && uint64(p.Padding) > uint64(d.Remaining()) {
		return cephosd.OSDPing{}, fmt.Errorf("padding of %d bytes exceeds the remaining %d: %w", p.Padding, d.Remaining(), wire.ErrLimit)
	}
	d.Raw(p.Padding)
	if err := d.Done(); err != nil {
		return cephosd.OSDPing{}, err
	}
	return p, nil
}
