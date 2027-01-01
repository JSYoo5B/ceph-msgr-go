package osd

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	c "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Reservations authorize space use and deletion changes the replica.
// Require exact operations and accounting fields, including the distinct
// legacy reservation layout without size estimates.

var (
	recoverySlot    = codec.Header{Type: ceph.OSDRecoveryReserveMessage, Version: 3, Compat: 2}
	backfillSlot    = codec.Header{Type: ceph.OSDBackfillReserveMessage, Version: 5, Compat: 4}
	oldBackfillSlot = codec.Header{Type: ceph.OSDBackfillReserveMessage, Version: 3, Compat: 3}
	recoveryDelete  = codec.Header{Type: ceph.OSDPGRecoveryDeleteMessage, Version: 2, Compat: 1}
	recoveryDeleted = codec.Header{Type: ceph.OSDPGRecoveryDeleteReplyMessage, Version: 2, Compat: 1}
	backfillRemove  = codec.Header{Type: ceph.OSDPGBackfillRemoveMessage, Version: 1, Compat: 1}
)

// EncodeOSDRecoveryReserve writes MOSDRecoveryReserve 3/2 within the frame limit.
func EncodeOSDRecoveryReserve(v c.OSDRecoveryReserve, l uint32) (message.Message, error) {
	if v.Op > 3 {
		return message.Message{}, c.ErrOSDPeerContent
	}
	e := new(wire.Encoder)
	EncodePGID(e, v.PG.PG)
	e.U32(v.QueryEpoch)
	e.U32(v.Op)
	e.U8(uint8(v.PG.Shard))
	e.U32(v.Priority)
	return osdPeerMessage(recoverySlot, osdPeerPriorityDefault, 0, e, nil, nil, l)
}

// DecodeOSDRecoveryReserve reads MOSDRecoveryReserve 3/2 and returns a zero value on failure.
func DecodeOSDRecoveryReserve(m message.Message, l uint32) (v c.OSDRecoveryReserve, err error) {
	defer codec.AbortDecode("MOSDRecoveryReserve", &v, &err)
	d, err := osdPeerDecoder(m, recoverySlot, l)
	if err != nil {
		return v, err
	}
	v.PG.PG = DecodePGID(d)
	v.QueryEpoch = d.U32()
	v.Op = d.U32()
	v.PG.Shard = int8(d.U8())
	v.Priority = d.U32()
	if v.Op > 3 {
		d.Fail(message.ErrFrame)
	}
	return v, d.Done()
}

// EncodeOSDBackfillReserve writes MOSDBackfillReserve 3/3 or 5/4 within the frame limit.
func EncodeOSDBackfillReserve(v c.OSDBackfillReserve, l uint32) (message.Message, error) {
	if v.Op > 5 {
		return message.Message{}, c.ErrOSDPeerContent
	}
	h := backfillSlot
	if v.Legacy {
		h = oldBackfillSlot
		v.Op = min(v.Op, 2)
	}
	e := new(wire.Encoder)
	EncodePGID(e, v.PG.PG)
	e.U32(v.QueryEpoch)
	e.U32(v.Op)
	e.U32(v.Priority)
	e.U8(uint8(v.PG.Shard))
	if !v.Legacy {
		e.U64(uint64(v.PrimaryBytes))
		e.U64(uint64(v.ShardBytes))
	}
	return osdPeerMessage(h, osdPeerPriorityDefault, 0, e, nil, nil, l)
}

// DecodeOSDBackfillReserve reads MOSDBackfillReserve 3/3 or 5/4 and returns a zero value on failure.
func DecodeOSDBackfillReserve(m message.Message, l uint32) (v c.OSDBackfillReserve, err error) {
	defer codec.AbortDecode("MOSDBackfillReserve", &v, &err)
	if m.Type == backfillSlot.Type && (m.Version != 3 || m.CompatVersion != 3) && (m.Version != 5 || m.CompatVersion != 4) {
		return v, fmt.Errorf("%w: %w: header %d/%d, admitted 3/3 or 5/4", c.ErrOSDPeerVersion, wire.ErrVersion, m.Version, m.CompatVersion)
	}
	h := backfillSlot
	if m.Version == 3 {
		v.Legacy = true
		h = oldBackfillSlot
	}
	d, err := osdPeerDecoder(m, h, l)
	if err != nil {
		return v, err
	}
	v.PG.PG = DecodePGID(d)
	v.QueryEpoch = d.U32()
	v.Op = d.U32()
	v.Priority = d.U32()
	v.PG.Shard = int8(d.U8())
	if !v.Legacy {
		v.PrimaryBytes = int64(d.U64())
		v.ShardBytes = int64(d.U64())
	}
	if v.Op > 5 || v.Legacy && v.Op > 2 {
		d.Fail(message.ErrFrame)
	}
	return v, d.Done()
}

func appendObjects(e *wire.Encoder, h codec.Header, l uint32, objects []c.RecoveryObject, tail func(*wire.Encoder)) (message.Message, error) {
	if len(objects) > maxOSDPeerEntries {
		return message.Message{}, wire.ErrLimit
	}
	n := uint64(len(e.Data) + 4 + osdPeerMessageHeader)
	for _, o := range objects {
		n += uint64(hobjectWireSize(o.Object)) + 12
		if n > uint64(codec.Limit(l)) {
			return message.Message{}, wire.ErrLimit
		}
	}
	e.U32(uint32(len(objects)))
	for _, o := range objects {
		encodeHObject(e, o.Object)
		encodeEVersion(e, o.Version)
	}
	if tail != nil {
		tail(e)
	}
	return osdPeerMessage(h, osdPeerPriorityDefault, 0, e, nil, nil, l)
}
func recoveryObjects(d *wire.Decoder) []c.RecoveryObject {
	var objects []c.RecoveryObject
	for range d.Count(51, maxOSDPeerEntries) {
		o := c.RecoveryObject{Object: decodeHObject(d), Version: DecodeEVersion(d)}
		if d.Err() != nil {
			break
		}
		objects = append(objects, o)
	}
	return objects
}

// EncodeOSDPGRecoveryDelete writes MOSDPGRecoveryDelete 2/1 within the frame limit.
func EncodeOSDPGRecoveryDelete(v c.OSDPGRecoveryDelete, l uint32) (message.Message, error) {
	e := new(wire.Encoder)
	encodePGShard(e, v.From)
	encodeSPGID(e, v.PG)
	e.U32(v.MapEpoch)
	e.U32(v.MinEpoch)
	e.U64(v.Cost)
	return appendObjects(e, recoveryDelete, l, v.Objects, nil)
}

// DecodeOSDPGRecoveryDelete reads MOSDPGRecoveryDelete 2/1 and returns a zero value on failure.
func DecodeOSDPGRecoveryDelete(m message.Message, l uint32) (v c.OSDPGRecoveryDelete, err error) {
	defer codec.AbortDecode("MOSDPGRecoveryDelete", &v, &err)
	d, err := osdPeerDecoder(m, recoveryDelete, l)
	if err != nil {
		return v, err
	}
	v.From = decodeExactPGShard(d)
	v.PG = decodeExactSPGID(d)
	v.MapEpoch = d.U32()
	v.MinEpoch = d.U32()
	v.Cost = d.U64()
	v.Objects = recoveryObjects(d)
	return v, d.Done()
}

// EncodeOSDPGRecoveryDeleteReply writes MOSDPGRecoveryDeleteReply 2/1 within the frame limit.
func EncodeOSDPGRecoveryDeleteReply(v c.OSDPGRecoveryDeleteReply, l uint32) (message.Message, error) {
	e := new(wire.Encoder)
	EncodePGID(e, v.PG.PG)
	e.U32(v.MapEpoch)
	e.U32(v.MinEpoch)
	return appendObjects(e, recoveryDeleted, l, v.Objects, func(e *wire.Encoder) { e.U8(uint8(v.PG.Shard)); encodePGShard(e, v.From) })
}

// DecodeOSDPGRecoveryDeleteReply reads MOSDPGRecoveryDeleteReply 2/1 and returns a zero value on failure.
func DecodeOSDPGRecoveryDeleteReply(m message.Message, l uint32) (v c.OSDPGRecoveryDeleteReply, err error) {
	defer codec.AbortDecode("MOSDPGRecoveryDeleteReply", &v, &err)
	d, err := osdPeerDecoder(m, recoveryDeleted, l)
	if err != nil {
		return v, err
	}
	v.PG.PG = DecodePGID(d)
	v.MapEpoch = d.U32()
	v.MinEpoch = d.U32()
	v.Objects = recoveryObjects(d)
	v.PG.Shard = int8(d.U8())
	v.From = decodeExactPGShard(d)
	return v, d.Done()
}

// EncodeOSDPGBackfillRemove writes MOSDPGBackfillRemove 1/1 within the frame limit.
func EncodeOSDPGBackfillRemove(v c.OSDPGBackfillRemove, l uint32) (message.Message, error) {
	e := new(wire.Encoder)
	encodeSPGID(e, v.PG)
	e.U32(v.MapEpoch)
	return appendObjects(e, backfillRemove, l, v.Objects, nil)
}

// DecodeOSDPGBackfillRemove reads MOSDPGBackfillRemove 1/1 and returns a zero value on failure.
func DecodeOSDPGBackfillRemove(m message.Message, l uint32) (v c.OSDPGBackfillRemove, err error) {
	defer codec.AbortDecode("MOSDPGBackfillRemove", &v, &err)
	d, err := osdPeerDecoder(m, backfillRemove, l)
	if err != nil {
		return v, err
	}
	v.PG = decodeExactSPGID(d)
	v.MapEpoch = d.U32()
	v.Objects = recoveryObjects(d)
	return v, d.Done()
}
