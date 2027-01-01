package osd

import (
	"cmp"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// OSD-role control messages between an OSD and its MON and MGR. Types are from
// ceph/ceph/blob/v20.2.4/src/msg/Message.h; layouts and header versions are
// the pinned message headers named on each type. Each encoder writes the
// header version the pinned Tentacle encoder writes on an OSD's MON session,
// whose negotiated features include SERVER_NAUTILUS, SERVER_MIMIC, PGID64,
// PGPOOL3 and OSDENC; each decoder admits exactly that version and refuses
// any other with wire.ErrVersion, even inside the compat range. Nested state
// structures the library does not interpret travel as complete raw
// structures (version, compat, u32 length and payload) whose header is
// checked; their content is the consumer's. A message class that leaves its
// compat version at 0 goes out with compat equal to its version, because
// Message::encode replaces a zero compat (ceph/ceph/blob/v20.2.4/src/msg/Message.cc),
// so MOSDAlive, MOSDFull, MOSDPGCreated, MOSDPGReadyToMerge and both purged
// snaps messages are 1/1 on the wire.

// Mark-down echoes must identify the same request. PG creation, scrub,
// recovery and snapshot purge direct changes to persistent state, so no
// unrecognized instruction may be dropped. The accepting MON likewise
// needs complete boot, liveness and PG reports to decide map changes.
//
// Structure versions of the raw nested structures, from
// ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc: OSDSuperblock 11/5,
// pg_history_t 10/4 and PastIntervals 1/1 (pg_stat_t is PGStatVersion). A
// raw structure is admitted when its compat is at most
// the pinned version, as a pinned DECODE_START admits it.
const (
	superblockVersion    = 11
	pgHistoryVersion     = 10
	pastIntervalsVersion = 1
)

const MaxOSDControlEntries = 1 << 20

func encodeSPGID(e *wire.Encoder, pg cephosd.SPGID) {
	inner := wire.Encoder{}
	EncodePGID(&inner, pg.PG)
	inner.U8(uint8(pg.Shard))
	e.Struct(1, 1, inner.Data)
}

func decodeSPGID(d *wire.Decoder) cephosd.SPGID {
	v, p := d.Struct(1)
	pg := cephosd.SPGID{PG: DecodePGID(p), Shard: int8(p.U8())}
	codec.End(d, v, 1, p)
	return pg
}

func encodeEVersion(e *wire.Encoder, v ceph.EVersion) { e.U64(v.Version); e.U32(v.Epoch) }

func compareSPGID(a, b cephosd.SPGID) int {
	return cmp.Or(ComparePGID(a.PG, b.PG), cmp.Compare(a.Shard, b.Shard))
}

func checkAddresses(what string, addrs []ceph.Address) error {
	if len(addrs) > MaxOSDControlEntries {
		return fmt.Errorf("%w: %s has too many addresses", cephosd.ErrOSDControlContent, what)
	}
	return nil
}

// OSDControl refuses the built message unless its front and the 41-byte
// message header fit limit.
func OSDControl(h codec.Header, e *wire.Encoder, limit uint32) (message.Message, error) {
	limit = codec.Limit(limit)
	m := message.Message{Type: h.Type, Version: h.Version, CompatVersion: h.Compat, Priority: h.Priority, Front: e.Data}
	if m.FrameSize() > uint64(limit) {
		return message.Message{}, fmt.Errorf("%w: %w", cephosd.ErrOSDControlContent, wire.ErrLimit)
	}
	return m, nil
}

// EncodeOSDBoot builds MOSDBoot 7/7.
func EncodeOSDBoot(b cephosd.OSDBoot, limit uint32) (message.Message, error) {
	if uint64(len(b.Superblock))+41 > uint64(codec.Limit(limit)) {
		return message.Message{}, fmt.Errorf("%w: %w", cephosd.ErrOSDControlContent, wire.ErrLimit)
	}
	if !codec.CheckRawStructure(b.Superblock, superblockVersion) {
		return message.Message{}, fmt.Errorf("%w: superblock is not one OSDSuperblock structure", cephosd.ErrOSDControlContent)
	}
	if err := errors.Join(checkAddresses("hb_back_addrs", b.HBBackAddrs), checkAddresses("cluster_addrs", b.ClusterAddrs), checkAddresses("hb_front_addrs", b.HBFrontAddrs)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, b.PaxosVersion)
	e.Raw(b.Superblock)
	codec.EncodeAddresses(&e, b.HBBackAddrs)
	codec.EncodeAddresses(&e, b.ClusterAddrs)
	e.U32(b.BootEpoch)
	codec.EncodeAddresses(&e, b.HBFrontAddrs)
	codec.EncodeSortedStringMap(&e, b.Metadata)
	e.U64(b.OSDFeatures)
	return OSDControl(codec.Header{Type: ceph.OSDBootMessage, Version: 7, Compat: 7, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDAlive builds MOSDAlive 1/1.
func EncodeOSDAlive(a cephosd.OSDAlive, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, a.PaxosVersion)
	e.U32(a.Want)
	return OSDControl(codec.Header{Type: ceph.OSDAliveMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDFailure builds MOSDFailure 4/4.
func EncodeOSDFailure(f cephosd.OSDFailure, limit uint32) (message.Message, error) {
	if err := checkAddresses("target_addrs", f.TargetAddrs); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, f.PaxosVersion)
	e.Raw(f.FSID[:])
	e.U32(uint32(f.TargetOSD))
	codec.EncodeAddresses(&e, f.TargetAddrs)
	e.U32(f.Epoch)
	e.U8(f.Flags)
	e.U32(uint32(f.FailedFor))
	return OSDControl(codec.Header{Type: ceph.OSDFailureMessage, Version: 4, Compat: 4, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDMarkMeDown builds MOSDMarkMeDown 4/3.
func EncodeOSDMarkMeDown(m cephosd.OSDMarkMeDown, limit uint32) (message.Message, error) {
	if err := checkAddresses("target_addrs", m.TargetAddrs); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, m.PaxosVersion)
	e.Raw(m.FSID[:])
	e.U32(uint32(m.TargetOSD))
	codec.EncodeAddresses(&e, m.TargetAddrs)
	e.U32(m.Epoch)
	encodeBool(&e, m.RequestAck)
	encodeBool(&e, m.DownAndDead)
	return OSDControl(codec.Header{Type: ceph.OSDMarkMeDownMessage, Version: 4, Compat: 3, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDMarkMeDead builds MOSDMarkMeDead 1/1.
func EncodeOSDMarkMeDead(m cephosd.OSDMarkMeDead, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, m.PaxosVersion)
	e.Raw(m.FSID[:])
	e.U32(uint32(m.TargetOSD))
	e.U32(m.Epoch)
	return OSDControl(codec.Header{Type: ceph.OSDMarkMeDeadMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDFull builds MOSDFull 1/1.
func EncodeOSDFull(f cephosd.OSDFull, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, f.PaxosVersion)
	e.U32(f.MapEpoch)
	e.U32(f.State)
	return OSDControl(codec.Header{Type: ceph.OSDFullMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDBeacon builds MOSDBeacon 3/1. PGs is a vector: order and
// repetition are the consumer's.
func EncodeOSDBeacon(b cephosd.OSDBeacon, limit uint32) (message.Message, error) {
	if len(b.PGs) > MaxOSDControlEntries {
		return message.Message{}, fmt.Errorf("%w: too many beacon PGs", cephosd.ErrOSDControlContent)
	}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, b.PaxosVersion)
	e.U32(uint32(len(b.PGs)))
	for _, pg := range b.PGs {
		EncodePGID(&e, pg)
	}
	e.U32(b.MinLastEpochClean)
	codec.EncodeUTime(&e, b.LastPurgedSnapsScrub)
	e.U32(uint32(b.ReportInterval))
	return OSDControl(codec.Header{Type: ceph.OSDBeaconMessage, Version: 3, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDPGTemp builds MOSDPGTemp 2/1.
func EncodeOSDPGTemp(t cephosd.OSDPGTemp, limit uint32) (message.Message, error) {
	if len(t.PGTemp) > MaxOSDControlEntries || !codec.Ascending(t.PGTemp, func(a, b cephosd.PGTempEntry) int { return ComparePGID(a.PG, b.PG) }) {
		return message.Message{}, fmt.Errorf("%w: pg_temp keys are not strictly ascending", cephosd.ErrOSDControlContent)
	}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, t.PaxosVersion)
	e.U32(t.MapEpoch)
	e.U32(uint32(len(t.PGTemp)))
	for _, entry := range t.PGTemp {
		EncodePGID(&e, entry.PG)
		e.U32(uint32(len(entry.OSDs)))
		for _, osd := range entry.OSDs {
			e.U32(uint32(osd))
		}
	}
	encodeBool(&e, t.Forced)
	return OSDControl(codec.Header{Type: ceph.OSDPGTempMessage, Version: 2, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDPGCreated builds MOSDPGCreated 1/1.
func EncodeOSDPGCreated(c cephosd.OSDPGCreated, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, c.PaxosVersion)
	EncodePGID(&e, c.PG)
	return OSDControl(codec.Header{Type: ceph.OSDPGCreatedMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDPGReadyToMerge builds MOSDPGReadyToMerge 1/1.
func EncodeOSDPGReadyToMerge(r cephosd.OSDPGReadyToMerge, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, r.PaxosVersion)
	EncodePGID(&e, r.PG)
	encodeEVersion(&e, r.SourceVersion)
	encodeEVersion(&e, r.TargetVersion)
	e.U32(r.LastEpochStarted)
	e.U32(r.LastEpochClean)
	encodeBool(&e, r.Ready)
	return OSDControl(codec.Header{Type: ceph.OSDPGReadyToMergeMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeMonGetPurgedSnaps builds MMonGetPurgedSnaps 1/1.
func EncodeMonGetPurgedSnaps(g cephosd.MonGetPurgedSnaps, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, g.PaxosVersion)
	e.U32(g.Start)
	e.U32(g.Last)
	return OSDControl(codec.Header{Type: ceph.MonGetPurgedSnapsMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// exactDecoder admits exactly one header version and compat, an empty
// middle and data segment, and a complete frame within limit.
func exactDecoder(m message.Message, h codec.Header, limit uint32) (*wire.Decoder, error) {
	limit = codec.Limit(limit)
	if m.Type != h.Type || len(m.Middle) != 0 || len(m.Data) != 0 {
		return nil, message.ErrFrame
	}
	if m.Version != h.Version || m.CompatVersion != h.Compat {
		return nil, fmt.Errorf("%w: header %d/%d, admitted %d/%d", wire.ErrVersion, m.Version, m.CompatVersion, h.Version, h.Compat)
	}
	if m.FrameSize() > uint64(limit) {
		return nil, wire.ErrLimit
	}
	return wire.NewDecoderLimit(m.Front, limit), nil
}

// DecodeOSDMarkMeDown reads MOSDMarkMeDown 4/3, as a MON echoes it.
func DecodeOSDMarkMeDown(m message.Message, limit uint32) (r cephosd.OSDMarkMeDown, err error) {
	defer codec.AbortDecode("MOSDMarkMeDown", &r, &err)
	d, err := exactDecoder(m, codec.Header{Type: ceph.OSDMarkMeDownMessage, Version: 4, Compat: 3}, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = codec.DecodePaxos(d)
	copy(r.FSID[:], d.Raw(16))
	r.TargetOSD = int32(d.U32())
	r.TargetAddrs = codec.DecodeAddresses(d)
	r.Epoch = d.U32()
	r.RequestAck, r.DownAndDead = d.Bool(), d.Bool()
	if err := d.Done(); err != nil {
		return cephosd.OSDMarkMeDown{}, err
	}
	return r, nil
}

// DecodeMonGetPurgedSnapsReply reads MMonGetPurgedSnapsReply 1/1. Epochs,
// pools and intervals are in their encoded (ascending key) order.
func DecodeMonGetPurgedSnapsReply(m message.Message, limit uint32) (r cephosd.MonGetPurgedSnapsReply, err error) {
	defer codec.AbortDecode("MMonGetPurgedSnapsReply", &r, &err)
	d, err := exactDecoder(m, codec.Header{Type: ceph.MonGetPurgedSnapsReplyMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = codec.DecodePaxos(d)
	r.Start, r.Last = d.U32(), d.U32()
	n := d.Count(8, MaxOSDControlEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		epoch := cephosd.PurgedSnapsEpoch{Epoch: d.U32()}
		pools := d.Count(12, MaxOSDControlEntries)
		for j := 0; j < pools && d.Err() == nil; j++ {
			pool := cephosd.PurgedSnapsPool{Pool: int64(d.U64())}
			intervals := d.Count(16, MaxOSDControlEntries)
			for k := 0; k < intervals && d.Err() == nil; k++ {
				pool.Snaps = append(pool.Snaps, ceph.SnapInterval{Start: d.U64(), Length: d.U64()})
			}
			epoch.Pools = append(epoch.Pools, pool)
		}
		r.Epochs = append(r.Epochs, epoch)
	}
	if err := d.Done(); err != nil {
		return cephosd.MonGetPurgedSnapsReply{}, err
	}
	return r, nil
}

// DecodeOSDPGCreate2 reads MOSDPGCreate2 2/1.
func DecodeOSDPGCreate2(m message.Message, limit uint32) (c cephosd.OSDPGCreate2, err error) {
	defer codec.AbortDecode("MOSDPGCreate2", &c, &err)
	d, err := exactDecoder(m, codec.Header{Type: ceph.OSDPGCreate2Message, Version: 2, Compat: 1}, limit)
	if err != nil {
		return c, err
	}
	c.Epoch = d.U32()
	n := d.Count(6+17+1+12, MaxOSDControlEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		c.PGs = append(c.PGs, cephosd.PGCreate{PG: decodeSPGID(d), Epoch: d.U32(), Stamp: codec.DecodeUTime(d)})
	}
	n = d.Count(6+17+1+12, MaxOSDControlEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		c.Extra = append(c.Extra, cephosd.PGCreateExtra{PG: decodeSPGID(d), History: codec.RawStructure(d, pgHistoryVersion), PastIntervals: codec.RawStructure(d, pastIntervalsVersion)})
	}
	if err := d.Done(); err != nil {
		return cephosd.OSDPGCreate2{}, err
	}
	return c, nil
}

func decodeSPGIDs(d *wire.Decoder) []cephosd.SPGID {
	n := d.Count(6+17+1, MaxOSDControlEntries)
	out := make([]cephosd.SPGID, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, decodeSPGID(d))
	}
	return out
}

func encodeControlPGs(e *wire.Encoder, pgs []cephosd.SPGID) error {
	if len(pgs) > MaxOSDControlEntries {
		return fmt.Errorf("%w: too many PGs", cephosd.ErrOSDControlContent)
	}
	e.U32(uint32(len(pgs)))
	for _, pg := range pgs {
		encodeSPGID(e, pg)
	}
	return nil
}

// EncodeOSDScrub2 writes MOSDScrub2 1/1 with the caller's map epoch.
func EncodeOSDScrub2(s cephosd.OSDScrub2, limit uint32) (message.Message, error) {
	var e wire.Encoder
	e.Raw(s.FSID[:])
	e.U32(s.Epoch)
	if err := encodeControlPGs(&e, s.PGs); err != nil {
		return message.Message{}, err
	}
	encodeBool(&e, s.Repair)
	encodeBool(&e, s.Deep)
	return OSDControl(codec.Header{Type: ceph.OSDScrub2Message, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}

// EncodeOSDForceRecovery writes MOSDForceRecovery 2/2 for a Mimic peer.
func EncodeOSDForceRecovery(r cephosd.OSDForceRecovery, limit uint32) (message.Message, error) {
	var e wire.Encoder
	e.Raw(r.FSID[:])
	if err := encodeControlPGs(&e, r.PGs); err != nil {
		return message.Message{}, err
	}
	e.U8(r.Options)
	return OSDControl(codec.Header{Type: ceph.OSDForceRecoveryMessage, Version: 2, Compat: 2, Priority: codec.MonPriorityDefault}, &e, limit)
}

// DecodeOSDScrub2 reads MOSDScrub2 1/1.
func DecodeOSDScrub2(m message.Message, limit uint32) (s cephosd.OSDScrub2, err error) {
	defer codec.AbortDecode("MOSDScrub2", &s, &err)
	d, err := exactDecoder(m, codec.Header{Type: ceph.OSDScrub2Message, Version: 1, Compat: 1}, limit)
	if err != nil {
		return s, err
	}
	copy(s.FSID[:], d.Raw(16))
	s.Epoch = d.U32()
	s.PGs = decodeSPGIDs(d)
	s.Repair, s.Deep = d.Bool(), d.Bool()
	if err := d.Done(); err != nil {
		return cephosd.OSDScrub2{}, err
	}
	return s, nil
}

// DecodeOSDForceRecovery reads MOSDForceRecovery 2/2 and refuses the 1/1
// form.
func DecodeOSDForceRecovery(m message.Message, limit uint32) (f cephosd.OSDForceRecovery, err error) {
	defer codec.AbortDecode("MOSDForceRecovery", &f, &err)
	d, err := exactDecoder(m, codec.Header{Type: ceph.OSDForceRecoveryMessage, Version: 2, Compat: 2}, limit)
	if err != nil {
		return f, err
	}
	copy(f.FSID[:], d.Raw(16))
	f.PGs = decodeSPGIDs(d)
	f.Options = d.U8()
	if err := d.Done(); err != nil {
		return cephosd.OSDForceRecovery{}, err
	}
	return f, nil
}

func encodeBool(e *wire.Encoder, v bool) {
	if v {
		e.U8(1)
	} else {
		e.U8(0)
	}
}
