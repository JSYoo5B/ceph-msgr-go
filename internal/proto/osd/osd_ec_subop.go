package osd

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// An EC operation binds shard offsets to the data segment. Only the
// listed layouts define that split and how to carry the opaque remainder.

// The legacy and optimized EC backends share these sub-operations.
// The nested ECSubWrite, ECSubWriteReply, ECSubRead and ECSubReadReply
// layouts are determined from
// ceph/ceph/blob/v20.2.4/src/osd/ECMsgTypes.cc and
// ceph/ceph/blob/v21.2.2/src/osd/ECMsgTypes.cc.
//
// The session's features and the release of the sender select the version of
// a nested structure. The library carries each in the form it was written,
// with the version as a field and the bytes after the decoded identity raw:
//
//   - ECSubWrite: 5/1 with SERVER_TENTACLE, whose ObjectStore transaction
//     puts its write data in the message's data segment; 4/1 without it, the
//     whole transaction inside the structure.
//   - ECSubReadReply: with SERVER_TENTACLE 2/2 from Tentacle and 3/2 from
//     Umbrella, whose read buffers are in the message's data segment; 1/1
//     without it, the buffers inside the structure.
//   - ECSubRead: with OSD_FADVISE_FLAGS (bit 46) 3/2 from Tentacle and 4/2
//     from Umbrella. SERVER_TENTACLE does not select it.
//
// ECSubReadReply 3 and ECSubRead 4 append OMAP fields to the previous
// version, whatever the peer's release and the content. Both keep compat 2,
// so a Tentacle OSD skips them. cephosd.ECSubRead and cephosd.ECSubReadReply
// describe them.
//
// ECSubRead 2/1 is refused. Both encoders write it without OSD_FADVISE_FLAGS,
// with the extents as pair<u64,u64>. The pinned
// ECSubRead::decode converts pairs only for struct_v 1 and reads struct_v 2
// extents as tuple<u64,u64,u32>, so no pinned decoder reads the 2/1 form,
// and every stock OSD of both releases has OSD_FADVISE_FLAGS, so no such peer
// writes it. The decoder refuses 2/1 like any other unwritten form.
//
// A stock OSD also rewrites the shard of an EC sub-operation from a
// connection without SERVER_TENTACLE (OSD::ms_fast_dispatch); the decoders
// deliver the shard as written.

var (
	ecWriteHeader      = codec.Header{Type: ceph.OSDECSubOpWriteMessage, Version: 2, Compat: 1, Data: true}
	ecWriteReplyHeader = codec.Header{Type: ceph.OSDECSubOpWriteReplyMessage, Version: 2, Compat: 1}
	ecReadHeader       = codec.Header{Type: ceph.OSDECSubOpReadMessage, Version: 4, Compat: 1}
	ecReadReplyHeader  = codec.Header{Type: ceph.OSDECSubOpReadReplyMessage, Version: 2, Compat: 1, Data: true}
)

// ecCompat is the compat each pinned nested version is written with.
func ecCompat(versions map[uint8]uint8, version uint8) (uint8, error) {
	compat, ok := versions[version]
	if !ok {
		return 0, fmt.Errorf("%w: structure version %d is not written by a pinned encoder", cephosd.ErrOSDPeerContent, version)
	}
	return compat, nil
}

var (
	ecSubWriteVersions     = map[uint8]uint8{5: 1, 4: 1}
	ecSubReadVersions      = map[uint8]uint8{4: 2, 3: 2}
	ecSubReadReplyVersions = map[uint8]uint8{3: 2, 2: 2, 1: 1}
)

// ecStructure reads a nested structure written in one of the pinned
// (version, compat) forms and returns its version and payload decoder.
func ecStructure(d *wire.Decoder, versions map[uint8]uint8) (uint8, *wire.Decoder) {
	header := d.Raw(2)
	payload := d.Bytes()
	var version uint8
	if d.Err() == nil {
		version = header[0]
		if compat, ok := versions[version]; !ok || header[1] != compat {
			d.Fail(fmt.Errorf("%w: structure %d/%d is not written by a pinned encoder", wire.ErrVersion, header[0], header[1]))
		}
	}
	return version, wire.NewDecoderLimit(payload, uint32(len(payload)))
}

// rest returns the unread remainder of a structure payload as a copy.
func rest(p *wire.Decoder) []byte {
	n := p.Remaining()
	if n < 0 || p.Err() != nil {
		return nil
	}
	return cloneRaw(p.Raw(uint32(n)))
}

// EncodeOSDECSubOpWrite builds MOSDECSubOpWrite 2/1.
func EncodeOSDECSubOpWrite(w cephosd.OSDECSubOpWrite, limit uint32) (message.Message, error) {
	compat, err := ecCompat(ecSubWriteVersions, w.Op.Version)
	if err != nil {
		return message.Message{}, err
	}
	if err := osdPeerBound(limit, len(w.Op.Rest), len(w.Data)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSPGID(&e, w.PG)
	e.U32(w.MapEpoch)
	encodeStructure(&e, w.Op.Version, compat, func(e *wire.Encoder) {
		encodePGShard(e, w.Op.From)
		e.U64(w.Op.TID)
		encodeOSDReqID(e, w.Op.ReqID)
		e.Raw(w.Op.Rest)
	})
	e.U32(w.MinEpoch)
	encodeTrace(&e, w.Trace)
	return osdPeerMessage(ecWriteHeader, osdPeerPriorityDefault, 0, &e, nil, w.Data, limit)
}

// DecodeOSDECSubOpWrite reads MOSDECSubOpWrite 2/1. Data aliases the
// message's data segment.
func DecodeOSDECSubOpWrite(m message.Message, limit uint32) (w cephosd.OSDECSubOpWrite, err error) {
	defer codec.AbortDecode("MOSDECSubOpWrite", &w, &err)
	d, err := osdPeerDecoder(m, ecWriteHeader, limit)
	if err != nil {
		return w, err
	}
	w.PG = decodeExactSPGID(d)
	w.MapEpoch = d.U32()
	version, p := ecStructure(d, ecSubWriteVersions)
	w.Op = cephosd.ECSubWrite{Version: version, From: decodeExactPGShard(p), TID: p.U64(), ReqID: decodeOSDReqID(p)}
	w.Op.Rest = rest(p)
	d.Fail(p.Err())
	w.MinEpoch = d.U32()
	w.Trace = decodeTrace(d)
	if err := d.Done(); err != nil {
		return cephosd.OSDECSubOpWrite{}, err
	}
	w.Data = m.Data
	return w, nil
}

// EncodeOSDECSubOpWriteReply builds MOSDECSubOpWriteReply 2/1.
func EncodeOSDECSubOpWriteReply(r cephosd.OSDECSubOpWriteReply, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeSPGID(&e, r.PG)
	e.U32(r.MapEpoch)
	encodeStructure(&e, 1, 1, func(e *wire.Encoder) {
		encodePGShard(e, r.Op.From)
		e.U64(r.Op.TID)
		encodeEVersion(e, r.Op.LastComplete)
		encodeBool(e, r.Op.Committed)
		encodeBool(e, r.Op.Applied)
	})
	e.U32(r.MinEpoch)
	encodeTrace(&e, r.Trace)
	return osdPeerMessage(ecWriteReplyHeader, osdPeerPriorityHigh, 0, &e, nil, nil, limit)
}

// DecodeOSDECSubOpWriteReply reads MOSDECSubOpWriteReply 2/1.
func DecodeOSDECSubOpWriteReply(m message.Message, limit uint32) (r cephosd.OSDECSubOpWriteReply, err error) {
	defer codec.AbortDecode("MOSDECSubOpWriteReply", &r, &err)
	d, err := osdPeerDecoder(m, ecWriteReplyHeader, limit)
	if err != nil {
		return r, err
	}
	r.PG = decodeExactSPGID(d)
	r.MapEpoch = d.U32()
	p := exactStructure(d, 1, 1)
	r.Op = cephosd.ECSubWriteReply{From: decodeExactPGShard(p), TID: p.U64(), LastComplete: DecodeEVersion(p), Committed: p.Bool(), Applied: p.Bool()}
	exactEnd(d, p)
	r.MinEpoch = d.U32()
	r.Trace = decodeTrace(d)
	if err := d.Done(); err != nil {
		return cephosd.OSDECSubOpWriteReply{}, err
	}
	return r, nil
}

// EncodeOSDECSubOpRead builds MOSDECSubOpRead 4/1.
func EncodeOSDECSubOpRead(r cephosd.OSDECSubOpRead, limit uint32) (message.Message, error) {
	compat, err := ecCompat(ecSubReadVersions, r.Op.Version)
	if err != nil {
		return message.Message{}, err
	}
	if err := osdPeerBound(limit, len(r.Op.Rest)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSPGID(&e, r.PG)
	e.U32(r.MapEpoch)
	encodeStructure(&e, r.Op.Version, compat, func(e *wire.Encoder) {
		encodePGShard(e, r.Op.From)
		e.U64(r.Op.TID)
		e.Raw(r.Op.Rest)
	})
	e.U32(r.MinEpoch)
	encodeTrace(&e, r.Trace)
	e.U64(r.Cost)
	return osdPeerMessage(ecReadHeader, osdPeerPriorityDefault, 0, &e, nil, nil, limit)
}

// DecodeOSDECSubOpRead reads MOSDECSubOpRead 4/1 and refuses versions 1 to
// 3, and a nested ECSubRead other than 3/2 and 4/2 (above).
func DecodeOSDECSubOpRead(m message.Message, limit uint32) (r cephosd.OSDECSubOpRead, err error) {
	defer codec.AbortDecode("MOSDECSubOpRead", &r, &err)
	d, err := osdPeerDecoder(m, ecReadHeader, limit)
	if err != nil {
		return r, err
	}
	r.PG = decodeExactSPGID(d)
	r.MapEpoch = d.U32()
	version, p := ecStructure(d, ecSubReadVersions)
	r.Op = cephosd.ECSubRead{Version: version, From: decodeExactPGShard(p), TID: p.U64()}
	r.Op.Rest = rest(p)
	d.Fail(p.Err())
	r.MinEpoch = d.U32()
	r.Trace = decodeTrace(d)
	r.Cost = d.U64()
	if err := d.Done(); err != nil {
		return cephosd.OSDECSubOpRead{}, err
	}
	return r, nil
}

// EncodeOSDECSubOpReadReply builds MOSDECSubOpReadReply 2/1.
func EncodeOSDECSubOpReadReply(r cephosd.OSDECSubOpReadReply, limit uint32) (message.Message, error) {
	compat, err := ecCompat(ecSubReadReplyVersions, r.Op.Version)
	if err != nil {
		return message.Message{}, err
	}
	if err := osdPeerBound(limit, len(r.Op.Rest), len(r.Data)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSPGID(&e, r.PG)
	e.U32(r.MapEpoch)
	encodeStructure(&e, r.Op.Version, compat, func(e *wire.Encoder) {
		encodePGShard(e, r.Op.From)
		e.U64(r.Op.TID)
		e.Raw(r.Op.Rest)
	})
	e.U32(r.MinEpoch)
	encodeTrace(&e, r.Trace)
	return osdPeerMessage(ecReadReplyHeader, osdPeerPriorityDefault, 0, &e, nil, r.Data, limit)
}

// DecodeOSDECSubOpReadReply reads MOSDECSubOpReadReply 2/1. Data aliases the
// message's data segment.
func DecodeOSDECSubOpReadReply(m message.Message, limit uint32) (r cephosd.OSDECSubOpReadReply, err error) {
	defer codec.AbortDecode("MOSDECSubOpReadReply", &r, &err)
	d, err := osdPeerDecoder(m, ecReadReplyHeader, limit)
	if err != nil {
		return r, err
	}
	r.PG = decodeExactSPGID(d)
	r.MapEpoch = d.U32()
	version, p := ecStructure(d, ecSubReadReplyVersions)
	r.Op = cephosd.ECSubReadReply{Version: version, From: decodeExactPGShard(p), TID: p.U64()}
	r.Op.Rest = rest(p)
	d.Fail(p.Err())
	r.MinEpoch = d.U32()
	r.Trace = decodeTrace(d)
	if err := d.Done(); err != nil {
		return cephosd.OSDECSubOpReadReply{}, err
	}
	r.Data = m.Data
	return r, nil
}
