package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A scrub reservation or result can authorize repair. Require the exact
// request scope and map format before passing either to the consumer.

// Wire order determined from Ceph v20.2.4 src/messages/MOSDScrubReserve.h,
// src/messages/MOSDRepScrub.h and src/messages/MOSDRepScrubMap.h.
var (
	reserveHeader  = codec.Header{Type: ceph.OSDScrubReserveMessage, Version: 3, Compat: 1}
	scrubHeader    = codec.Header{Type: ceph.OSDRepScrubMessage, Version: 9, Compat: 6}
	scrubMapHeader = codec.Header{Type: ceph.OSDRepScrubMapMessage, Version: 2, Compat: 1, Data: true}
)

// EncodeOSDScrubReserve checks the operation and whole message size.
func EncodeOSDScrubReserve(v cephosd.OSDScrubReserve, limit uint32) (message.Message, error) {
	if v.Op < cephosd.ScrubRequest || v.Op > cephosd.ScrubReject {
		return message.Message{}, cephosd.ErrOSDPeerContent
	}
	var e wire.Encoder
	encodeSPGID(&e, v.PG)
	e.U32(v.MapEpoch)
	e.U32(uint32(v.Op))
	encodePGShard(&e, v.From)
	e.U32(v.Nonce)
	encodeBool(&e, v.WaitForResources)
	return osdPeerMessage(reserveHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDScrubReserve reads a bounded 3/1 reservation.
func DecodeOSDScrubReserve(m message.Message, limit uint32) (v cephosd.OSDScrubReserve, err error) {
	defer codec.AbortDecode("MOSDScrubReserve", &v, &err)
	d, err := osdPeerDecoder(m, reserveHeader, limit)
	if err != nil {
		return v, err
	}
	v.PG = decodeExactSPGID(d)
	v.MapEpoch = d.U32()
	v.Op = cephosd.ScrubReserveOp(d.U32())
	if v.Op < cephosd.ScrubRequest || v.Op > cephosd.ScrubReject {
		d.Fail(message.ErrFrame)
	}
	v.From = decodeExactPGShard(d)
	v.Nonce = d.U32()
	v.WaitForResources = d.Bool()
	if err = d.Done(); err != nil {
		return cephosd.OSDScrubReserve{}, err
	}
	return v, nil
}

// EncodeOSDRepScrub bounds both object names before encoding the request.
func EncodeOSDRepScrub(v cephosd.OSDRepScrub, limit uint32) (message.Message, error) {
	if err := osdPeerBound(limit, hobjectWireSize(v.Start), hobjectWireSize(v.End)); err != nil {
		return message.Message{}, err
	}
	var e wire.Encoder
	EncodePGID(&e, v.PG.PG)
	encodeEVersion(&e, v.ScrubFrom)
	encodeEVersion(&e, v.ScrubTo)
	e.U32(v.MapEpoch)
	encodeBool(&e, v.Chunky)
	encodeHObject(&e, v.Start)
	encodeHObject(&e, v.End)
	encodeBool(&e, v.Deep)
	e.U8(uint8(v.PG.Shard))
	e.U32(^uint32(0))
	e.U32(v.MinEpoch)
	encodeBool(&e, v.AllowPreemption)
	e.U32(uint32(v.Priority))
	encodeBool(&e, v.HighPriority)
	return osdPeerMessage(scrubHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDRepScrub reads a bounded 9/6 request with the pinned seed.
func DecodeOSDRepScrub(m message.Message, limit uint32) (v cephosd.OSDRepScrub, err error) {
	defer codec.AbortDecode("MOSDRepScrub", &v, &err)
	d, err := osdPeerDecoder(m, scrubHeader, limit)
	if err != nil {
		return v, err
	}
	v.PG.PG = DecodePGID(d)
	v.ScrubFrom = DecodeEVersion(d)
	v.ScrubTo = DecodeEVersion(d)
	v.MapEpoch = d.U32()
	v.Chunky = d.Bool()
	v.Start = decodeHObject(d)
	v.End = decodeHObject(d)
	v.Deep = d.Bool()
	v.PG.Shard = int8(d.U8())
	if d.U32() != ^uint32(0) {
		d.Fail(message.ErrFrame)
	}
	v.MinEpoch = d.U32()
	v.AllowPreemption = d.Bool()
	v.Priority = int32(d.U32())
	v.HighPriority = d.Bool()
	if err = d.Done(); err != nil {
		return cephosd.OSDRepScrub{}, err
	}
	return v, nil
}

// EncodeOSDRepScrubMap includes the borrowed map bytes in the size check.
func EncodeOSDRepScrubMap(v cephosd.OSDRepScrubMap, limit uint32) (message.Message, error) {
	var e wire.Encoder
	encodeSPGID(&e, v.PG)
	e.U32(v.MapEpoch)
	encodePGShard(&e, v.From)
	encodeBool(&e, v.Preempted)
	return osdPeerMessage(scrubMapHeader, osdPeerPriorityDefault, 0, &e, nil, v.Map, limit)
}

// DecodeOSDRepScrubMap reads a bounded 2/1 reply and aliases its data.
func DecodeOSDRepScrubMap(m message.Message, limit uint32) (v cephosd.OSDRepScrubMap, err error) {
	defer codec.AbortDecode("MOSDRepScrubMap", &v, &err)
	d, err := osdPeerDecoder(m, scrubMapHeader, limit)
	if err != nil {
		return v, err
	}
	v.PG = decodeExactSPGID(d)
	v.MapEpoch = d.U32()
	v.From = decodeExactPGShard(d)
	v.Preempted = d.Bool()
	if err = d.Done(); err != nil {
		return cephosd.OSDRepScrubMap{}, err
	}
	v.Map = m.Data
	return v, nil
}
