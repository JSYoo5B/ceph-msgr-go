package msgr

import (
	"cmp"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// OSD control messages at an accepting MON (internal/monrole part 3): the
// MON-side decoders of what the OSD role's encoders in osd_control.go write
// (the same structures and header versions), and the encoders of the MON's
// MOSDPGCreate2 and MMonGetPurgedSnapsReply, whose OSD-side decoders are
// there too. The MON's acknowledgement of MOSDMarkMeDown is EncodeOSDMarkMeDown
// (the pinned MON echoes the request). The whole message, header included,
// is bounded before decoding.

func monOSD(m message.Message, typ, version, compat uint16, limit uint32) (*wire.Decoder, error) {
	return monDecoder(m, typ, version, compat, false, false, limit)
}

// DecodeOSDBoot reads MOSDBoot 7/7.
func DecodeOSDBoot(m message.Message, limit uint32) (b OSDBoot, err error) {
	defer monWrap("MOSDBoot", &err)
	d, err := monOSD(m, OSDBootMessage, 7, 7, limit)
	if err != nil {
		return b, err
	}
	b.PaxosVersion = decodeMonPaxos(d)
	b.Superblock = rawStructure(d, superblockVersion)
	b.HBBackAddrs = DecodeAddresses(d)
	b.ClusterAddrs = DecodeAddresses(d)
	b.BootEpoch = d.U32()
	b.HBFrontAddrs = DecodeAddresses(d)
	b.Metadata = decodeSortedStringMap(d)
	b.OSDFeatures = d.U64()
	return b, monDone(d)
}

// DecodeOSDAlive reads MOSDAlive 1/1.
func DecodeOSDAlive(m message.Message, limit uint32) (a OSDAlive, err error) {
	defer monWrap("MOSDAlive", &err)
	d, err := monOSD(m, OSDAliveMessage, 1, 1, limit)
	if err != nil {
		return a, err
	}
	a.PaxosVersion = decodeMonPaxos(d)
	a.Want = d.U32()
	return a, monDone(d)
}

// DecodeOSDFailure reads MOSDFailure 4/4.
func DecodeOSDFailure(m message.Message, limit uint32) (f OSDFailure, err error) {
	defer monWrap("MOSDFailure", &err)
	d, err := monOSD(m, OSDFailureMessage, 4, 4, limit)
	if err != nil {
		return f, err
	}
	f.PaxosVersion = decodeMonPaxos(d)
	f.FSID = decodeFSID(d)
	f.TargetOSD = int32(d.U32())
	f.TargetAddrs = DecodeAddresses(d)
	f.Epoch = d.U32()
	f.Flags = d.U8()
	f.FailedFor = int32(d.U32())
	return f, monDone(d)
}

// DecodeMonOSDMarkMeDown reads MOSDMarkMeDown 4/3 at the MON, bounding the
// whole message first.
func DecodeMonOSDMarkMeDown(m message.Message, limit uint32) (OSDMarkMeDown, error) {
	if m.FrameSize() > uint64(limit) {
		return OSDMarkMeDown{}, fmt.Errorf("MOSDMarkMeDown: %w", wire.ErrLimit)
	}
	if m.Type == OSDMarkMeDownMessage && (m.Version != 4 || m.CompatVersion != 3) {
		return OSDMarkMeDown{}, fmt.Errorf("MOSDMarkMeDown: %w: header %d/%d, admitted 4/3", ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	return DecodeOSDMarkMeDown(m, limit)
}

// DecodeOSDMarkMeDead reads MOSDMarkMeDead 1/1.
func DecodeOSDMarkMeDead(m message.Message, limit uint32) (r OSDMarkMeDead, err error) {
	defer monWrap("MOSDMarkMeDead", &err)
	d, err := monOSD(m, OSDMarkMeDeadMessage, 1, 1, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = decodeMonPaxos(d)
	r.FSID = decodeFSID(d)
	r.TargetOSD = int32(d.U32())
	r.Epoch = d.U32()
	return r, monDone(d)
}

// DecodeOSDFull reads MOSDFull 1/1.
func DecodeOSDFull(m message.Message, limit uint32) (f OSDFull, err error) {
	defer monWrap("MOSDFull", &err)
	d, err := monOSD(m, OSDFullMessage, 1, 1, limit)
	if err != nil {
		return f, err
	}
	f.PaxosVersion = decodeMonPaxos(d)
	f.MapEpoch, f.State = d.U32(), d.U32()
	return f, monDone(d)
}

// DecodeOSDBeacon reads MOSDBeacon 3/1; PGs keep their encoded order.
func DecodeOSDBeacon(m message.Message, limit uint32) (b OSDBeacon, err error) {
	defer monWrap("MOSDBeacon", &err)
	d, err := monOSD(m, OSDBeaconMessage, 3, 1, limit)
	if err != nil {
		return b, err
	}
	b.PaxosVersion = decodeMonPaxos(d)
	n := d.Count(17, maxMonEntries)
	b.PGs = make([]PGID, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		b.PGs = append(b.PGs, decodePGID(d))
	}
	b.MinLastEpochClean = d.U32()
	b.LastPurgedSnapsScrub = decodeUTime(d)
	b.ReportInterval = int32(d.U32())
	return b, monDone(d)
}

// DecodeOSDPGTemp reads MOSDPGTemp 2/1; PGs strictly ascending.
func DecodeOSDPGTemp(m message.Message, limit uint32) (t OSDPGTemp, err error) {
	defer monWrap("MOSDPGTemp", &err)
	d, err := monOSD(m, OSDPGTempMessage, 2, 1, limit)
	if err != nil {
		return t, err
	}
	t.PaxosVersion = decodeMonPaxos(d)
	t.MapEpoch = d.U32()
	n := d.Count(17+4, maxMonEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		entry := PGTempEntry{PG: decodePGID(d)}
		osds := d.Count(4, maxMonEntries)
		for j := 0; j < osds && d.Err() == nil; j++ {
			entry.OSDs = append(entry.OSDs, int32(d.U32()))
		}
		t.PGTemp = append(t.PGTemp, entry)
	}
	if !ascending(t.PGTemp, func(a, b PGTempEntry) int { return comparePGID(a.PG, b.PG) }) {
		d.Fail(fmt.Errorf("%w: pg_temp keys are not strictly ascending", ErrFrame))
	}
	t.Forced = d.Bool()
	return t, monDone(d)
}

// DecodeOSDPGCreated reads MOSDPGCreated 1/1.
func DecodeOSDPGCreated(m message.Message, limit uint32) (c OSDPGCreated, err error) {
	defer monWrap("MOSDPGCreated", &err)
	d, err := monOSD(m, OSDPGCreatedMessage, 1, 1, limit)
	if err != nil {
		return c, err
	}
	c.PaxosVersion = decodeMonPaxos(d)
	c.PG = decodePGID(d)
	return c, monDone(d)
}

// DecodeOSDPGReadyToMerge reads MOSDPGReadyToMerge 1/1.
func DecodeOSDPGReadyToMerge(m message.Message, limit uint32) (r OSDPGReadyToMerge, err error) {
	defer monWrap("MOSDPGReadyToMerge", &err)
	d, err := monOSD(m, OSDPGReadyToMergeMessage, 1, 1, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = decodeMonPaxos(d)
	r.PG = decodePGID(d)
	r.SourceVersion = EVersion{Version: d.U64(), Epoch: d.U32()}
	r.TargetVersion = EVersion{Version: d.U64(), Epoch: d.U32()}
	r.LastEpochStarted, r.LastEpochClean = d.U32(), d.U32()
	r.Ready = d.Bool()
	return r, monDone(d)
}

// DecodeMonGetPurgedSnaps reads MMonGetPurgedSnaps 1/1.
func DecodeMonGetPurgedSnaps(m message.Message, limit uint32) (g MonGetPurgedSnaps, err error) {
	defer monWrap("MMonGetPurgedSnaps", &err)
	d, err := monOSD(m, MonGetPurgedSnapsMessage, 1, 1, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = decodeMonPaxos(d)
	g.Start, g.Last = d.U32(), d.U32()
	return g, monDone(d)
}

// EncodeMonGetPurgedSnapsReply builds MMonGetPurgedSnapsReply 1/1: epochs,
// pools and intervals each strictly ascending by key, as their maps encode.
func EncodeMonGetPurgedSnapsReply(r MonGetPurgedSnapsReply, limit uint32) (message.Message, error) {
	if !ascending(r.Epochs, func(a, b PurgedSnapsEpoch) int { return cmp.Compare(a.Epoch, b.Epoch) }) {
		return message.Message{}, fmt.Errorf("%w: epochs are not strictly ascending", ErrMonMessageContent)
	}
	e := newMonEncoder(limit)
	e.Paxos(r.PaxosVersion)
	e.U32(r.Start)
	e.U32(r.Last)
	e.U32(uint32(len(r.Epochs)))
	for _, epoch := range r.Epochs {
		if !ascending(epoch.Pools, func(a, b PurgedSnapsPool) int { return cmp.Compare(a.Pool, b.Pool) }) {
			return message.Message{}, fmt.Errorf("%w: pools are not strictly ascending", ErrMonMessageContent)
		}
		e.U32(epoch.Epoch)
		e.U32(uint32(len(epoch.Pools)))
		for _, pool := range epoch.Pools {
			if !ascending(pool.Snaps, func(a, b SnapInterval) int { return cmp.Compare(a.Start, b.Start) }) {
				return message.Message{}, fmt.Errorf("%w: snapshot intervals are not strictly ascending", ErrMonMessageContent)
			}
			e.U64(uint64(pool.Pool))
			e.U32(uint32(len(pool.Snaps)))
			for _, s := range pool.Snaps {
				e.U64(s.Start)
				e.U64(s.Length)
			}
		}
	}
	return e.message(MonGetPurgedSnapsReplyMessage, 1, 1, monPriorityDefault, nil, nil, limit)
}

// EncodeOSDPGCreate2 builds MOSDPGCreate2 2/1: PGs and Extra strictly
// ascending by spg_t, each extra a complete pg_history_t and PastIntervals.
func EncodeOSDPGCreate2(c OSDPGCreate2, limit uint32) (message.Message, error) {
	if !ascending(c.PGs, func(a, b PGCreate) int { return compareSPGID(a.PG, b.PG) }) ||
		!ascending(c.Extra, func(a, b PGCreateExtra) int { return compareSPGID(a.PG, b.PG) }) {
		return message.Message{}, fmt.Errorf("%w: PGs are not strictly ascending", ErrMonMessageContent)
	}
	e := newMonEncoder(limit)
	e.U32(c.Epoch)
	spg := func(pg SPGID) {
		e.Struct(1, 1, func(b *monEncoder) {
			b.U8(1)
			b.U64(pg.PG.Pool)
			b.U32(pg.PG.Seed)
			b.U32(0xffffffff)
			b.U8(uint8(pg.Shard))
		})
	}
	e.U32(uint32(len(c.PGs)))
	for _, pg := range c.PGs {
		spg(pg.PG)
		e.U32(pg.Epoch)
		e.UTime(pg.Stamp)
	}
	e.U32(uint32(len(c.Extra)))
	for _, x := range c.Extra {
		spg(x.PG)
		e.RawStructure("pg_history_t", x.History, pgHistoryVersion)
		e.RawStructure("PastIntervals", x.PastIntervals, pastIntervalsVersion)
	}
	return e.message(OSDPGCreate2Message, 2, 1, monPriorityDefault, nil, nil, limit)
}
