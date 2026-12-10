package osd

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Erasure-coded sub-operations (internal/osdrole part 2), shared by the
// legacy and optimized EC backends. Sources are named in osd_peering.go; the
// nested ECSubWrite, ECSubWriteReply, ECSubRead and ECSubReadReply are
// ceph/ceph/blob/v20.2.4/src/osd/ECMsgTypes.cc.
//
// Two nested structures select their version by the session's features,
// and the library carries each in the form it was written, with the version
// as a field and the bytes after the decoded identity raw:
//
//   - ECSubWrite: 5/1 with SERVER_TENTACLE, whose ObjectStore transaction
//     puts its write data in the message's data segment; 4/1 without it, the
//     whole transaction inside the structure.
//   - ECSubReadReply: 2/2 with SERVER_TENTACLE, whose read buffers are in the
//     message's data segment; 1/1 without it, the buffers inside the
//     structure.
//
// ECSubRead is admitted only as 3/2. Its encoder writes 3/2 with
// OSD_FADVISE_FLAGS (bit 46) and 2/1 without it, with the extents as
// pair<u64,u64>; SERVER_TENTACLE does not select it. The pinned
// ECSubRead::decode converts pairs only for struct_v 1 and reads struct_v 2
// extents as tuple<u64,u64,u32>, so no pinned decoder reads the 2/1 form,
// and every Tentacle OSD has OSD_FADVISE_FLAGS, so no Tentacle peer writes
// it. The decoder refuses 2/1 like any other unwritten form.
//
// A stock OSD also rewrites the shard of an EC sub-operation from a
// connection without SERVER_TENTACLE (OSD::ms_fast_dispatch); the decoders
// deliver the shard as written.

// ECSubWrite is the identity of an ECSubWrite: its structure version (4 or
// 5, above), the sending shard, the sub-operation TID the reply returns and
// the originating request. Rest is the remainder of the structure as
// written: object, statistics, transaction, versions, log entries, temporary
// objects, hit-set history, pg_committed_to and the backfill flag.
type ECSubWrite struct {
	Version uint8
	From    PGShard
	TID     uint64
	ReqID   OSDReqID
	Rest    []byte
}

// ECSubWriteReply is an ECSubWriteReply (structure 1/1), decoded whole.
type ECSubWriteReply struct {
	From               PGShard
	TID                uint64
	LastComplete       EVersion
	Committed, Applied bool
}

// ECSubRead is the identity of an ECSubRead: its structure version (3,
// above), the sending shard and the TID the reply returns. Rest is the
// remainder as written: extents to read, attributes to read and subchunks.
type ECSubRead struct {
	Version uint8
	From    PGShard
	TID     uint64
	Rest    []byte
}

// ECSubReadReply is the identity of an ECSubReadReply: its structure version
// (2 or 1, above), the replying shard and the TID of the read it answers.
// Rest is the remainder as written: buffer lengths and results (version 2)
// or buffers (version 1), attributes and errors.
type ECSubReadReply struct {
	Version uint8
	From    PGShard
	TID     uint64
	Rest    []byte
}

// OSDECSubOpWrite is MOSDECSubOpWrite 2/1; version 1 is refused. Data is the
// message's data segment unchanged: the transaction's write data for an
// ECSubWrite of version 5.
type OSDECSubOpWrite struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubWrite
	Trace              BlkinTrace
	Data               []byte
}

// OSDECSubOpWriteReply is MOSDECSubOpWriteReply 2/1; version 1 is refused.
// A stock shard sends it at CEPH_MSG_PRIO_HIGH (ECBackend::sub_write_committed
// in ceph/ceph/blob/v20.2.4/src/osd/ECBackend.cc), which the encoder writes.
type OSDECSubOpWriteReply struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubWriteReply
	Trace              BlkinTrace
}

// OSDECSubOpRead is MOSDECSubOpRead 4/1; versions 1 to 3 are refused. Cost
// is the primary's mClock cost estimate (0 from a primary on the legacy
// scheduler).
type OSDECSubOpRead struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubRead
	Trace              BlkinTrace
	Cost               uint64
}

// OSDECSubOpReadReply is MOSDECSubOpReadReply 2/1; version 1 is refused.
// Data is the message's data segment unchanged: the read buffers for an
// ECSubReadReply of version 2.
type OSDECSubOpReadReply struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubReadReply
	Trace              BlkinTrace
	Data               []byte
}

var (
	ecWriteHeader      = osdPeerHeader{typ: ceph.OSDECSubOpWriteMessage, version: 2, compat: 1, data: true}
	ecWriteReplyHeader = osdPeerHeader{typ: ceph.OSDECSubOpWriteReplyMessage, version: 2, compat: 1}
	ecReadHeader       = osdPeerHeader{typ: ceph.OSDECSubOpReadMessage, version: 4, compat: 1}
	ecReadReplyHeader  = osdPeerHeader{typ: ceph.OSDECSubOpReadReplyMessage, version: 2, compat: 1, data: true}
)

// ecCompat is the compat each pinned nested version is written with.
func ecCompat(versions map[uint8]uint8, version uint8) (uint8, error) {
	compat, ok := versions[version]
	if !ok {
		return 0, fmt.Errorf("%w: structure version %d is not written by a pinned encoder", ErrOSDPeerContent, version)
	}
	return compat, nil
}

var (
	ecSubWriteVersions     = map[uint8]uint8{5: 1, 4: 1}
	ecSubReadVersions      = map[uint8]uint8{3: 2}
	ecSubReadReplyVersions = map[uint8]uint8{2: 2, 1: 1}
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
func EncodeOSDECSubOpWrite(w OSDECSubOpWrite, limit uint32) (message.Message, error) {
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
func DecodeOSDECSubOpWrite(m message.Message, limit uint32) (w OSDECSubOpWrite, err error) {
	defer codec.WrapDecode("EC sub-write", &err)
	d, err := osdPeerDecoder(m, ecWriteHeader, limit)
	if err != nil {
		return w, err
	}
	w.PG = decodeExactSPGID(d)
	w.MapEpoch = d.U32()
	version, p := ecStructure(d, ecSubWriteVersions)
	w.Op = ECSubWrite{Version: version, From: decodeExactPGShard(p), TID: p.U64(), ReqID: decodeOSDReqID(p)}
	w.Op.Rest = rest(p)
	d.Fail(p.Err())
	w.MinEpoch = d.U32()
	w.Trace = decodeTrace(d)
	if err := d.Done(); err != nil {
		return OSDECSubOpWrite{}, err
	}
	w.Data = m.Data
	return w, nil
}

// EncodeOSDECSubOpWriteReply builds MOSDECSubOpWriteReply 2/1.
func EncodeOSDECSubOpWriteReply(r OSDECSubOpWriteReply, limit uint32) (message.Message, error) {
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
func DecodeOSDECSubOpWriteReply(m message.Message, limit uint32) (r OSDECSubOpWriteReply, err error) {
	defer codec.WrapDecode("EC sub-write reply", &err)
	d, err := osdPeerDecoder(m, ecWriteReplyHeader, limit)
	if err != nil {
		return r, err
	}
	r.PG = decodeExactSPGID(d)
	r.MapEpoch = d.U32()
	p := exactStructure(d, 1, 1)
	r.Op = ECSubWriteReply{From: decodeExactPGShard(p), TID: p.U64(), LastComplete: DecodeEVersion(p), Committed: p.Bool(), Applied: p.Bool()}
	exactEnd(d, p)
	r.MinEpoch = d.U32()
	r.Trace = decodeTrace(d)
	if err := d.Done(); err != nil {
		return OSDECSubOpWriteReply{}, err
	}
	return r, nil
}

// EncodeOSDECSubOpRead builds MOSDECSubOpRead 4/1.
func EncodeOSDECSubOpRead(r OSDECSubOpRead, limit uint32) (message.Message, error) {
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
// 3, and a nested ECSubRead other than 3/2 (above).
func DecodeOSDECSubOpRead(m message.Message, limit uint32) (r OSDECSubOpRead, err error) {
	defer codec.WrapDecode("EC sub-read", &err)
	d, err := osdPeerDecoder(m, ecReadHeader, limit)
	if err != nil {
		return r, err
	}
	r.PG = decodeExactSPGID(d)
	r.MapEpoch = d.U32()
	version, p := ecStructure(d, ecSubReadVersions)
	r.Op = ECSubRead{Version: version, From: decodeExactPGShard(p), TID: p.U64()}
	r.Op.Rest = rest(p)
	d.Fail(p.Err())
	r.MinEpoch = d.U32()
	r.Trace = decodeTrace(d)
	r.Cost = d.U64()
	if err := d.Done(); err != nil {
		return OSDECSubOpRead{}, err
	}
	return r, nil
}

// EncodeOSDECSubOpReadReply builds MOSDECSubOpReadReply 2/1.
func EncodeOSDECSubOpReadReply(r OSDECSubOpReadReply, limit uint32) (message.Message, error) {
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
func DecodeOSDECSubOpReadReply(m message.Message, limit uint32) (r OSDECSubOpReadReply, err error) {
	defer codec.WrapDecode("EC sub-read reply", &err)
	d, err := osdPeerDecoder(m, ecReadReplyHeader, limit)
	if err != nil {
		return r, err
	}
	r.PG = decodeExactSPGID(d)
	r.MapEpoch = d.U32()
	version, p := ecStructure(d, ecSubReadReplyVersions)
	r.Op = ECSubReadReply{Version: version, From: decodeExactPGShard(p), TID: p.U64()}
	r.Op.Rest = rest(p)
	d.Fail(p.Err())
	r.MinEpoch = d.U32()
	r.Trace = decodeTrace(d)
	if err := d.Done(); err != nil {
		return OSDECSubOpReadReply{}, err
	}
	r.Data = m.Data
	return r, nil
}
