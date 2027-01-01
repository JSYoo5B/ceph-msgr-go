package mds

import (
	"bytes"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written. Wire facts determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1), src/messages/
// MMDSPeerRequest, MLock, MInodeFileCaps, MMDSTableRequest, MHeartbeat,
// MMDSPing, MMDSMetrics, MMDSScrub, MMDSScrubStats and MMDSQuiesceDb*
// headers, src/mds/mdstypes.cc, MDSPerfMetricTypes.h, QuiesceDbEncoding.h
// and src/common/DecayCounter.cc. Rank semantics remain consumer decisions.
// Ceph v21.2.2 src/messages/MMDSScrub.h adds this flag and writes 2/2
// even for operations whose payload is readable by a v20.2.6 rank.
const scrubDirtyRemoteDirfrag = 1 << 4

func decodeRank(p *cephmds.PeerMessage, msg message.Message, limit uint32) error {
	tid := msg.Transaction
	if msg.Type == ceph.ClientRequestMessage || msg.Type == ceph.ClientReplyMessage {
		h := peerHeaders[msg.Type]
		if msg.Version != h[0] || msg.CompatVersion != h[1] {
			return cephmds.ErrPeerMessageVersion
		}
		if msg.Type == ceph.ClientRequestMessage {
			v, err := decodeServerRequest(msg, featureFSBTime, limit)
			if err == nil && v.HeadVersion != 1 {
				return errNestedVersion
			}
			p.RankRequest = &cephmds.RankRequest{TID: tid, Request: v.ClientRequest}
			return err
		}
		v, err := DecodeClientReply(msg, limit)
		p.RankReply = &cephmds.RankReply{TID: tid, Reply: v}
		return err
	}
	d, src, err := peerFront(msg, msg.Type, limit)
	if err != nil {
		return err
	}
	switch msg.Type {
	case ceph.MDSPeerRequestMessage:
		v := &cephmds.PeerRequest{TID: tid, ReqID: decodeReqID(d), Attempt: d.U32(), Op: int16(d.U16()), Flags: d.U16(), LockType: d.U16(), Object: rankObject(d)}
		if n := d.Count(38, MaxPeerEntries); n > 0 {
			v.AuthPins = make([]cephmds.RankObject, n)
			for i := range v.AuthPins {
				v.AuthPins[i] = rankObject(d)
				if d.Err() != nil {
					return d.Err()
				}
			}
		}
		v.Source, v.Destination = decodePeerFilePath(d), decodePeerFilePath(d)
		v.Witnesses = decodePeerRankSet(d)
		v.Stamp = decodeTime(d)
		v.Inode, v.InodeVersion, v.SourceRank = orNil(d.Bytes()), d.U64(), int32(d.U32())
		v.Stray, v.SourceSnap, v.DestinationSnap = orNil(d.Bytes()), orNil(d.Bytes()), orNil(d.Bytes())
		v.AlternateName = d.String()
		p.PeerRequest = v
	case ceph.MDSLockMessage:
		p.Lock = &cephmds.Lock{TID: tid, Asker: int32(d.U32()), Action: int32(d.U32()), ReqID: decodeReqID(d), LockType: d.U16(), Object: rankObject(d), Data: orNil(d.Bytes())}
	case ceph.MDSInodeFileCapsMessage:
		p.InodeFileCaps = &cephmds.InodeFileCaps{TID: tid, Ino: d.U64(), Caps: d.U32()}
	case ceph.MDSTableRequestMessage:
		p.TableRequest = &cephmds.TableRequest{TID: tid, Table: d.U16(), Op: int16(d.U16()), ReqID: d.U64(), Body: orNil(d.Bytes())}
	case ceph.MDSPingMessage:
		p.RankPing = &cephmds.RankPing{TID: tid, Sequence: d.U64()}
	case ceph.MDSHeartbeatMessage:
		v := &cephmds.Heartbeat{TID: tid, Load: decodeLoad(d), Beat: int32(d.U32())}
		if n := d.Count(8, MaxPeerEntries); n > 0 {
			v.Imports = make([]cephmds.RankImport, n)
			for i := range v.Imports {
				v.Imports[i] = cephmds.RankImport{Rank: int32(d.U32()), Load: math.Float32frombits(d.U32())}
				if i > 0 && v.Imports[i-1].Rank >= v.Imports[i].Rank {
					return cephmds.ErrPeerMessageContent
				}
			}
		}
		p.Heartbeat = v
	case ceph.MDSMetricsMessage:
		// v21.2.2 src/mds/MDSPerfMetricTypes.h appends subvolume and
		// rank metrics after the client map. Only the v1 prefix is exposed.
		version, compat := d.U8(), d.U8()
		payload := d.Bytes()
		b := wire.NewDecoderLimit(payload, uint32(len(payload)))
		b.Fail(d.Err())
		if version < 1 || version > 3 || compat != 1 {
			b.Fail(errNestedVersion)
		}
		p.RankMetrics = &cephmds.RankMetrics{TID: tid, Sequence: b.U64(), Rank: int32(b.U32()), Clients: rawCollection(b, payload, walkMetrics)}
		codec.End(d, version, 1, b)
	case ceph.MDSScrubMessage:
		p.Scrub = &cephmds.Scrub{TID: tid, Op: int32(d.U32()), Ino: d.U64(), Fragments: rawCollection(d, src, walkFragments), Tag: d.String(), Origin: d.U64(), Flags: d.U32()}
		if msg.Version == 1 && p.Scrub.Flags&scrubDirtyRemoteDirfrag != 0 {
			d.Fail(contentError("dirty remote dirfrag requires scrub 2/2"))
		}
	case ceph.MDSScrubStatsMessage:
		p.ScrubStats = &cephmds.ScrubStats{TID: tid, Epoch: d.U32(), Tags: rawCollection(d, src, walkTags), Update: decodeBool(d), Aborting: decodeBool(d), Failures: rawCollection(d, src, walkFailures), Paths: rawCollection(d, src, walkPaths), Counters: rawCollection(d, src, walkCounters)}
	case ceph.MDSQuiesceListingMessage, ceph.MDSQuiesceAckMessage:
		outer := peerNested(d, 1, 1)
		origin := outer.U64()
		b := peerNested(outer, 1, 1)
		ver := peerNested(b, 1, 1)
		epoch, version := ver.U32(), ver.U64()
		b.Fail(ver.Done())
		if msg.Type == ceph.MDSQuiesceListingMessage {
			p.QuiesceListing = &cephmds.QuiesceListing{TID: tid, Origin: origin, Epoch: epoch, Version: version, Age: b.U64(), Sets: rawCollection(b, src, walkSets)}
		} else {
			p.QuiesceAck = &cephmds.QuiesceAck{TID: tid, Origin: origin, Epoch: epoch, Version: version, Roots: rawCollection(b, src, walkRoots)}
		}
		outer.Fail(b.Done())
		d.Fail(outer.Done())
	}
	return d.Done()
}

func rankObject(d *wire.Decoder) cephmds.RankObject {
	b := peerNested(d, 2, 2)
	o := cephmds.RankObject{Ino: b.U64(), DirFrag: decodeDirFrag(b), Name: b.String(), Snap: b.U64()}
	d.Fail(b.Done())
	return o
}

func putRankObject(e *wire.Encoder, o cephmds.RankObject) {
	var b wire.Encoder
	b.U64(o.Ino)
	encodeDirFrag(&b, o.DirFrag)
	b.String(o.Name)
	b.U64(o.Snap)
	e.Struct(2, 2, b.Data)
}

func decodeLoad(d *wire.Decoder) (v cephmds.RankLoad) {
	b := peerNested(d, 2, 2)
	for _, vec := range []*[5]float64{&v.Auth, &v.All} {
		a := peerNested(b, 2, 2)
		for i := range vec {
			c := peerNested(a, 5, 4)
			vec[i] = math.Float64frombits(c.U64())
			a.Fail(c.Done())
		}
		b.Fail(a.Done())
	}
	for _, x := range []*float64{&v.RequestRate, &v.CacheHitRate, &v.QueueLength, &v.CPU} {
		*x = math.Float64frombits(b.U64())
	}
	d.Fail(b.Done())
	return v
}

func putLoad(e *wire.Encoder, v cephmds.RankLoad) {
	var b wire.Encoder
	for _, vec := range [][5]float64{v.Auth, v.All} {
		var a wire.Encoder
		for _, x := range vec {
			var c wire.Encoder
			c.U64(math.Float64bits(x))
			a.Struct(5, 4, c.Data)
		}
		b.Struct(2, 2, a.Data)
	}
	for _, x := range []float64{v.RequestRate, v.CacheHitRate, v.QueueLength, v.CPU} {
		b.U64(math.Float64bits(x))
	}
	e.Struct(2, 2, b.Data)
}

// The native unordered maps do not imply a key order. Walk all counts
// and nested lengths without allocating the consumer's collection.
var (
	walkTags      = setOf(4, func(d *wire.Decoder) orderKey { return orderKey{s: d.String()} })
	walkFragments = setOf(4, func(d *wire.Decoder) orderKey { return dirFragKey(cephmds.DirFrag{Frag: d.U32()}) })
	walkFailures  = listOf(8, func(d *wire.Decoder) {
		d.Bytes()
		walkList(d, 8, func(d *wire.Decoder) { d.U32(); walkList(d, 8, fixed(8)) })
	})
	walkPaths    = listOf(12, func(d *wire.Decoder) { d.U64(); d.Bytes() })
	walkCounters = listOf(36, func(d *wire.Decoder) { d.Bytes(); d.Raw(32) })
	walkMetrics  = listOf(22, func(d *wire.Decoder) {
		skipEntityInst(d)
		b := peerNested(d, 4, 1)
		b.U32()
		structOf(1, 1, fixed(16))(b)
		for range 3 {
			structOf(3, 1, func(v *wire.Decoder) { v.Raw(8); decodeBool(v); v.Raw(24) })(b)
		}
		for range 6 {
			structOf(1, 1, func(v *wire.Decoder) { v.Raw(16); decodeBool(v) })(b)
		}
		d.Fail(b.Done())
	})
	walkRoots   = listOf(19, func(d *wire.Decoder) { d.Bytes(); structOf(1, 1, fixed(9))(d) })
	walkState   = structOf(1, 1, fixed(9))
	walkMembers = listOf(26, func(d *wire.Decoder) {
		d.Bytes()
		structOf(1, 1, func(b *wire.Decoder) { walkState(b); decodeBool(b) })(d)
	})
	walkSets = listOf(53, func(d *wire.Decoder) {
		d.Bytes()
		structOf(1, 1, func(b *wire.Decoder) { b.U64(); walkState(b); b.Raw(16); walkMembers(b) })(d)
	})
)

func encodeRank(typ uint16, tid uint64, p cephmds.PeerMessage, limit uint32) (message.Message, error) {
	var e wire.Encoder
	var err error
	// Check consumer-sized fields before copying them. The final framed
	// check also accounts for the fixed parts and nested length prefixes.
	var size uint64
	within := func(lengths ...int) bool {
		for _, n := range lengths {
			size += uint64(n)
		}
		err = peerWithinSize(limit, size)
		return err == nil
	}
	put := func(dst *wire.Encoder, name string, raw []byte, walk valueReader) {
		if err == nil && within(len(raw)) {
			err = putCollection(dst, name, raw, walk)
		}
	}
	switch typ {
	case ceph.ClientRequestMessage:
		r := p.RankRequest.Request
		if !within(len(r.Data), len(r.Path.Path), len(r.Path2.Path), len(r.AlternateName), len(r.FscryptAuth), len(r.FscryptFile)) {
			break
		}
		if len(r.GIDs) > int(MaxRequestGIDs) || len(r.Releases) > int(MaxRequestReleases) || len(r.Releases) > math.MaxUint16 {
			return message.Message{}, contentError("rank request: %w", wire.ErrLimit)
		}
		if !within(8*len(r.GIDs), requestReleaseBytes*len(r.Releases)) {
			break
		}
		for _, rel := range r.Releases {
			if !within(len(rel.DentryName)) {
				return message.Message{}, err
			}
		}
		// StrayManager constructs MClientRequest without a CephFS feature
		// bitset. FS_BTIME is negotiated but the request head is v1.
		if r.Retry > 255 || r.Forward > 255 || r.OwnerUID != r.CallerUID || r.OwnerGID != r.CallerGID {
			return message.Message{}, contentError("request fields not representable in head 1")
		}
		front := encodeRequestFront(r, 1)
		if err := peerWithin(limit, front, r.Data); err != nil {
			return message.Message{}, err
		}
		return message.Message{Type: typ, Priority: peerPriority, Version: 6, CompatVersion: 1, Transaction: tid, Front: front, Data: bytes.Clone(r.Data)}, nil
	case ceph.ClientReplyMessage:
		msg, err := EncodeClientReply(p.RankReply.Reply, tid, limit)
		if err != nil {
			return message.Message{}, contentError("rank reply: %w", err)
		}
		return msg, nil
	case ceph.MDSPeerRequestMessage:
		v := p.PeerRequest
		if err = checkCount("auth pins", len(v.AuthPins)); err != nil {
			break
		}
		if err = checkRankSet("witnesses", v.Witnesses); err != nil {
			break
		}
		if !within(len(v.Object.Name), len(v.Source.Path), len(v.Destination.Path), len(v.Inode), len(v.Stray), len(v.SourceSnap), len(v.DestinationSnap), len(v.AlternateName), 4*len(v.Witnesses)) {
			break
		}
		encodeReqID(&e, v.ReqID)
		e.U32(v.Attempt)
		e.U16(uint16(v.Op))
		e.U16(v.Flags)
		e.U16(v.LockType)
		putRankObject(&e, v.Object)
		e.U32(uint32(len(v.AuthPins)))
		for _, o := range v.AuthPins {
			if !within(38, len(o.Name)) {
				return message.Message{}, err
			}
			putRankObject(&e, o)
		}
		encodeFilePath(&e, v.Source)
		encodeFilePath(&e, v.Destination)
		encodeRankSet(&e, v.Witnesses)
		encodeTime(&e, v.Stamp)
		e.Bytes(v.Inode)
		e.U64(v.InodeVersion)
		e.U32(uint32(v.SourceRank))
		e.Bytes(v.Stray)
		e.Bytes(v.SourceSnap)
		e.Bytes(v.DestinationSnap)
		e.String(v.AlternateName)
	case ceph.MDSLockMessage:
		v := p.Lock
		if !within(len(v.Object.Name), len(v.Data)) {
			break
		}
		e.U32(uint32(v.Asker))
		e.U32(uint32(v.Action))
		encodeReqID(&e, v.ReqID)
		e.U16(v.LockType)
		putRankObject(&e, v.Object)
		e.Bytes(v.Data)
	case ceph.MDSInodeFileCapsMessage:
		e.U64(p.InodeFileCaps.Ino)
		e.U32(p.InodeFileCaps.Caps)
	case ceph.MDSTableRequestMessage:
		v := p.TableRequest
		if !within(len(v.Body)) {
			break
		}
		e.U16(v.Table)
		e.U16(uint16(v.Op))
		e.U64(v.ReqID)
		e.Bytes(v.Body)
	case ceph.MDSPingMessage:
		e.U64(p.RankPing.Sequence)
	case ceph.MDSHeartbeatMessage:
		v := p.Heartbeat
		if err = checkAscending("imports", len(v.Imports), func(i int) orderKey { return s32Key(v.Imports[i].Rank) }); err != nil || !within(8*len(v.Imports)) {
			break
		}
		putLoad(&e, v.Load)
		e.U32(uint32(v.Beat))
		e.U32(uint32(len(v.Imports)))
		for _, a := range v.Imports {
			e.U32(uint32(a.Rank))
			e.U32(math.Float32bits(a.Load))
		}
	case ceph.MDSMetricsMessage:
		v := p.RankMetrics
		var b wire.Encoder
		b.U64(v.Sequence)
		b.U32(uint32(v.Rank))
		put(&b, "clients", v.Clients, walkMetrics)
		e.Struct(1, 1, b.Data)
	case ceph.MDSScrubMessage:
		v := p.Scrub
		if !within(len(v.Tag)) {
			break
		}
		e.U32(uint32(v.Op))
		e.U64(v.Ino)
		put(&e, "fragments", v.Fragments, walkFragments)
		e.String(v.Tag)
		e.U64(v.Origin)
		e.U32(v.Flags)
	case ceph.MDSScrubStatsMessage:
		v := p.ScrubStats
		e.U32(v.Epoch)
		put(&e, "tags", v.Tags, walkTags)
		encodeBool(&e, v.Update)
		encodeBool(&e, v.Aborting)
		put(&e, "failures", v.Failures, walkFailures)
		put(&e, "paths", v.Paths, walkPaths)
		put(&e, "counters", v.Counters, walkCounters)
	case ceph.MDSQuiesceListingMessage, ceph.MDSQuiesceAckMessage:
		var outer, b, ver wire.Encoder
		version := func(origin uint64, epoch uint32, v uint64) {
			outer.U64(origin)
			ver.U32(epoch)
			ver.U64(v)
			b.Struct(1, 1, ver.Data)
		}
		if v := p.QuiesceListing; v != nil {
			version(v.Origin, v.Epoch, v.Version)
			b.U64(v.Age)
			put(&b, "sets", v.Sets, walkSets)
		} else {
			v := p.QuiesceAck
			version(v.Origin, v.Epoch, v.Version)
			put(&b, "roots", v.Roots, walkRoots)
		}
		outer.Struct(1, 1, b.Data)
		e.Struct(1, 1, outer.Data)
	}
	if err != nil {
		return message.Message{}, err
	}
	m, err := peerMessage(typ, tid, e.Data, limit)
	if err == nil && typ == ceph.MDSScrubMessage && p.Scrub.Flags&scrubDirtyRemoteDirfrag != 0 {
		m.Version, m.CompatVersion = 2, 2
	}
	return m, err
}
