package osd

import (
	"cmp"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// OSD control messages at an accepting MON: the
// MON-side decoders of what the OSD role's encoders in internal/proto/osd write
// (the same structures and header versions), and the encoders of the MON's
// MOSDPGCreate2 and MMonGetPurgedSnapsReply, whose OSD-side decoders are
// there too. The MON's acknowledgement of MOSDMarkMeDown is EncodeOSDMarkMeDown
// (the pinned MON echoes the request). The whole message, header included,
// is bounded before decoding.

// DecodeOSDBoot reads MOSDBoot 7/7.
func DecodeOSDBoot(m message.Message, limit uint32) (b cephosd.OSDBoot, err error) {
	defer codec.AbortDecode("MOSDBoot", &b, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDBootMessage, Version: 7, Compat: 7}, limit)
	if err != nil {
		return b, err
	}
	b.PaxosVersion = codec.DecodePaxos(d)
	b.Superblock = codec.RawStructure(d, superblockVersion)
	b.HBBackAddrs = codec.DecodeAddresses(d)
	b.ClusterAddrs = codec.DecodeAddresses(d)
	b.BootEpoch = d.U32()
	b.HBFrontAddrs = codec.DecodeAddresses(d)
	b.Metadata = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
	b.OSDFeatures = d.U64()
	return b, d.Done()
}

// DecodeOSDAlive reads MOSDAlive 1/1.
func DecodeOSDAlive(m message.Message, limit uint32) (a cephosd.OSDAlive, err error) {
	defer codec.AbortDecode("MOSDAlive", &a, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDAliveMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return a, err
	}
	a.PaxosVersion = codec.DecodePaxos(d)
	a.Want = d.U32()
	return a, d.Done()
}

// DecodeOSDFailure reads MOSDFailure 4/4.
func DecodeOSDFailure(m message.Message, limit uint32) (f cephosd.OSDFailure, err error) {
	defer codec.AbortDecode("MOSDFailure", &f, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDFailureMessage, Version: 4, Compat: 4}, limit)
	if err != nil {
		return f, err
	}
	f.PaxosVersion = codec.DecodePaxos(d)
	f.FSID = codec.DecodeFSID(d)
	f.TargetOSD = int32(d.U32())
	f.TargetAddrs = codec.DecodeAddresses(d)
	f.Epoch = d.U32()
	f.Flags = d.U8()
	f.FailedFor = int32(d.U32())
	return f, d.Done()
}

// DecodeMonOSDMarkMeDown reads MOSDMarkMeDown 4/3 at the MON, bounding the
// whole message first.
func DecodeMonOSDMarkMeDown(m message.Message, limit uint32) (decoded cephosd.OSDMarkMeDown, decodeErr error) {
	defer codec.AbortDecode("MOSDMarkMeDown", &decoded, &decodeErr)
	limit = codec.Limit(limit)
	if m.FrameSize() > uint64(limit) {
		return cephosd.OSDMarkMeDown{}, fmt.Errorf("MOSDMarkMeDown: %w", wire.ErrLimit)
	}
	if m.Type == ceph.OSDMarkMeDownMessage && (m.Version != 4 || m.CompatVersion != 3) {
		return cephosd.OSDMarkMeDown{}, fmt.Errorf("MOSDMarkMeDown: %w: header %d/%d, admitted 4/3", ceph.ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	return DecodeOSDMarkMeDown(m, limit)
}

// DecodeOSDMarkMeDead reads MOSDMarkMeDead 1/1.
func DecodeOSDMarkMeDead(m message.Message, limit uint32) (r cephosd.OSDMarkMeDead, err error) {
	defer codec.AbortDecode("MOSDMarkMeDead", &r, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDMarkMeDeadMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = codec.DecodePaxos(d)
	r.FSID = codec.DecodeFSID(d)
	r.TargetOSD = int32(d.U32())
	r.Epoch = d.U32()
	return r, d.Done()
}

// DecodeOSDFull reads MOSDFull 1/1.
func DecodeOSDFull(m message.Message, limit uint32) (f cephosd.OSDFull, err error) {
	defer codec.AbortDecode("MOSDFull", &f, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDFullMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return f, err
	}
	f.PaxosVersion = codec.DecodePaxos(d)
	f.MapEpoch, f.State = d.U32(), d.U32()
	return f, d.Done()
}

// DecodeOSDBeacon reads MOSDBeacon 3/1; PGs keep their encoded order.
func DecodeOSDBeacon(m message.Message, limit uint32) (b cephosd.OSDBeacon, err error) {
	defer codec.AbortDecode("MOSDBeacon", &b, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDBeaconMessage, Version: 3, Compat: 1}, limit)
	if err != nil {
		return b, err
	}
	b.PaxosVersion = codec.DecodePaxos(d)
	n := d.Count(17, codec.MaxMonEntries)
	b.PGs = make([]ceph.PGID, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		b.PGs = append(b.PGs, DecodePGID(d))
	}
	b.MinLastEpochClean = d.U32()
	b.LastPurgedSnapsScrub = codec.DecodeUTime(d)
	b.ReportInterval = int32(d.U32())
	return b, d.Done()
}

// DecodeOSDPGTemp reads MOSDPGTemp 2/1; PGs strictly ascending.
func DecodeOSDPGTemp(m message.Message, limit uint32) (t cephosd.OSDPGTemp, err error) {
	defer codec.AbortDecode("MOSDPGTemp", &t, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDPGTempMessage, Version: 2, Compat: 1}, limit)
	if err != nil {
		return t, err
	}
	t.PaxosVersion = codec.DecodePaxos(d)
	t.MapEpoch = d.U32()
	n := d.Count(17+4, codec.MaxMonEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		entry := cephosd.PGTempEntry{PG: DecodePGID(d)}
		osds := d.Count(4, codec.MaxMonEntries)
		for j := 0; j < osds && d.Err() == nil; j++ {
			entry.OSDs = append(entry.OSDs, int32(d.U32()))
		}
		t.PGTemp = append(t.PGTemp, entry)
	}
	if !codec.Ascending(t.PGTemp, func(a, b cephosd.PGTempEntry) int { return ComparePGID(a.PG, b.PG) }) {
		d.Fail(fmt.Errorf("%w: pg_temp keys are not strictly ascending", message.ErrFrame))
	}
	t.Forced = d.Bool()
	return t, d.Done()
}

// DecodeOSDPGCreated reads MOSDPGCreated 1/1.
func DecodeOSDPGCreated(m message.Message, limit uint32) (c cephosd.OSDPGCreated, err error) {
	defer codec.AbortDecode("MOSDPGCreated", &c, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDPGCreatedMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return c, err
	}
	c.PaxosVersion = codec.DecodePaxos(d)
	c.PG = DecodePGID(d)
	return c, d.Done()
}

// DecodeOSDPGReadyToMerge reads MOSDPGReadyToMerge 1/1.
func DecodeOSDPGReadyToMerge(m message.Message, limit uint32) (r cephosd.OSDPGReadyToMerge, err error) {
	defer codec.AbortDecode("MOSDPGReadyToMerge", &r, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.OSDPGReadyToMergeMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = codec.DecodePaxos(d)
	r.PG = DecodePGID(d)
	r.SourceVersion = ceph.EVersion{Version: d.U64(), Epoch: d.U32()}
	r.TargetVersion = ceph.EVersion{Version: d.U64(), Epoch: d.U32()}
	r.LastEpochStarted, r.LastEpochClean = d.U32(), d.U32()
	r.Ready = d.Bool()
	return r, d.Done()
}

// DecodeMonGetPurgedSnaps reads MMonGetPurgedSnaps 1/1.
func DecodeMonGetPurgedSnaps(m message.Message, limit uint32) (g cephosd.MonGetPurgedSnaps, err error) {
	defer codec.AbortDecode("MMonGetPurgedSnaps", &g, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonGetPurgedSnapsMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.Start, g.Last = d.U32(), d.U32()
	return g, d.Done()
}

// EncodeMonGetPurgedSnapsReply builds MMonGetPurgedSnapsReply 1/1: epochs,
// pools and intervals each strictly ascending by key, as their maps encode.
func EncodeMonGetPurgedSnapsReply(r cephosd.MonGetPurgedSnapsReply, limit uint32) (message.Message, error) {
	if !codec.Ascending(r.Epochs, func(a, b cephosd.PurgedSnapsEpoch) int { return cmp.Compare(a.Epoch, b.Epoch) }) {
		return message.Message{}, fmt.Errorf("%w: epochs are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, r.PaxosVersion)
	e.U32(r.Start)
	e.U32(r.Last)
	e.U32(uint32(len(r.Epochs)))
	for _, epoch := range r.Epochs {
		if !codec.Ascending(epoch.Pools, func(a, b cephosd.PurgedSnapsPool) int { return cmp.Compare(a.Pool, b.Pool) }) {
			return message.Message{}, fmt.Errorf("%w: pools are not strictly ascending", ceph.ErrMonMessageContent)
		}
		e.U32(epoch.Epoch)
		e.U32(uint32(len(epoch.Pools)))
		for _, pool := range epoch.Pools {
			if !codec.Ascending(pool.Snaps, func(a, b ceph.SnapInterval) int { return cmp.Compare(a.Start, b.Start) }) {
				return message.Message{}, fmt.Errorf("%w: snapshot intervals are not strictly ascending", ceph.ErrMonMessageContent)
			}
			e.U64(uint64(pool.Pool))
			e.U32(uint32(len(pool.Snaps)))
			for _, s := range pool.Snaps {
				e.U64(s.Start)
				e.U64(s.Length)
			}
		}
	}
	return e.Message(codec.Header{Type: ceph.MonGetPurgedSnapsReplyMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// EncodeOSDPGCreate2 builds MOSDPGCreate2 2/1: PGs and Extra strictly
// ascending by spg_t, each extra a complete pg_history_t and PastIntervals.
func EncodeOSDPGCreate2(c cephosd.OSDPGCreate2, limit uint32) (message.Message, error) {
	if !codec.Ascending(c.PGs, func(a, b cephosd.PGCreate) int { return compareSPGID(a.PG, b.PG) }) ||
		!codec.Ascending(c.Extra, func(a, b cephosd.PGCreateExtra) int { return compareSPGID(a.PG, b.PG) }) {
		return message.Message{}, fmt.Errorf("%w: PGs are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U32(c.Epoch)
	spg := func(pg cephosd.SPGID) {
		// Reserve the fixed spg_t envelope, pg_t and shard together so
		// request encoders can use the same concrete writer without escaping.
		const spgSize = 6 + (1 + 8 + 4 + 4) + 1
		if e.Take(spgSize) {
			encodeSPGID(&e.Encoder, pg)
		}
	}
	e.U32(uint32(len(c.PGs)))
	for _, pg := range c.PGs {
		spg(pg.PG)
		e.U32(pg.Epoch)
		codec.EncodeUTime(e, pg.Stamp)
	}
	e.U32(uint32(len(c.Extra)))
	for _, x := range c.Extra {
		spg(x.PG)
		e.RawStructure("pg_history_t", x.History, pgHistoryVersion)
		e.RawStructure("PastIntervals", x.PastIntervals, pastIntervalsVersion)
	}
	return e.Message(codec.Header{Type: ceph.OSDPGCreate2Message, Version: 2, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}
