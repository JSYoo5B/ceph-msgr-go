package osd

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MOSDPing 5/4 (ceph/ceph/blob/v20.2.4/src/messages/MOSDPing.h): fsid,
// map_epoch, op, ping_stamp, a u32 padding length, up_from, mono_ping_stamp,
// mono_send_stamp, an optional delta_ub, then that many zero bytes. The pinned
// encoder always writes version 5 and pads to min_message_size counting only
// the 29 bytes before the padding length (OSDPingPadding); the decoder reads
// the version-5 fields and skips the padding. Version 4, which lacks the
// version-5 fields, is written by no pinned encoder and is refused.

// OSDPing ops (MOSDPing.h). A stock OSD sends PING, PING_REPLY and YOU_DIED;
// the others have no pinned sender or handler and are carried as received.
const (
	OSDPingHeartbeat      uint8 = 0
	OSDPingStartHeartbeat uint8 = 1
	OSDPingYouDied        uint8 = 2
	OSDPingStopHeartbeat  uint8 = 3
	OSDPingPing           uint8 = 4
	OSDPingReply          uint8 = 5
)

// osdPingPrefix is the encoded size of the fields before the padding
// length: fsid (16), map_epoch (4), op (1) and ping_stamp (8).
const osdPingPrefix = 29

// Span is a ceph::signedspan as encoded (include/encoding.h duration
// encoding): whole seconds and the nanosecond remainder, each an int32 with
// the sign of the span. It is kept as received.
type Span struct{ Seconds, Nanoseconds int32 }

// SpanOf is the encoding a stock sender writes for d.
func SpanOf(d time.Duration) Span {
	return Span{Seconds: int32(d / time.Second), Nanoseconds: int32(d % time.Second)}
}

// Duration is the span the encoding names.
func (s Span) Duration() time.Duration {
	return time.Duration(s.Seconds)*time.Second + time.Duration(s.Nanoseconds)
}

// OSDPing is MOSDPing version 5. Padding is the number of zero bytes after
// the version-5 fields (the encoded padding length). DeltaUB is nil when
// absent.
type OSDPing struct {
	FSID                         ceph.FSID
	MapEpoch                     uint32
	Op                           uint8
	PingStamp                    codec.UTime
	UpFrom                       uint32
	MonoPingStamp, MonoSendStamp Span
	DeltaUB                      *Span
	Padding                      uint32
}

// OSDPingPadding is the padding a stock encoder writes for min_message_size
// (osd_heartbeat_min_size on a stock OSD).
func OSDPingPadding(minMessageSize uint32) uint32 {
	if minMessageSize > osdPingPrefix {
		return minMessageSize - osdPingPrefix
	}
	return 0
}

func encodeSpan(e *wire.Encoder, s Span) { e.U32(uint32(s.Seconds)); e.U32(uint32(s.Nanoseconds)) }
func decodeSpan(d *wire.Decoder) Span {
	return Span{Seconds: int32(d.U32()), Nanoseconds: int32(d.U32())}
}

// EncodeOSDPing builds MOSDPing 5/4. A message whose front, padding included,
// with the 41-byte message header exceeds limit is refused before any
// allocation of the padding.
func EncodeOSDPing(p OSDPing, limit uint32) (message.Message, error) {
	size := uint64(osdPingPrefix) + 4 + 4 + 8 + 8 + 1 + uint64(p.Padding)
	if p.DeltaUB != nil {
		size += 8
	}
	if 41+size > uint64(limit) {
		return message.Message{}, fmt.Errorf("%w: ping of %d bytes: %w", ErrOSDControlContent, size, wire.ErrLimit)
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
// nothing may follow it; its bytes are not interpreted.
func DecodeOSDPing(m message.Message, limit uint32) (p OSDPing, err error) {
	defer codec.WrapDecode("heartbeat ping", &err)
	d, err := exactDecoder(m, ceph.OSDPingMessage, 5, 4, limit)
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
		return OSDPing{}, fmt.Errorf("padding of %d bytes exceeds the remaining %d: %w", p.Padding, d.Remaining(), wire.ErrLimit)
	}
	d.Raw(p.Padding)
	if err := d.Done(); err != nil {
		return OSDPing{}, err
	}
	return p, nil
}
