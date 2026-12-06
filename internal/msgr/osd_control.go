package msgr

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// OSD-role control messages between an OSD and its MON and MGR (protocol
// stage 3, internal/osdrole part 1). Types are from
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
const (
	// OSDPingMessage is sent and received: MOSDPing on heartbeat sessions,
	// header 5/4 both ways (messages/MOSDPing.h); any other header is refused.
	OSDPingMessage uint16 = 70

	// OSDBootMessage is sent: MOSDBoot with header 7/7 (messages/MOSDBoot.h).
	OSDBootMessage uint16 = 71

	// OSDFailureMessage is sent: MOSDFailure with header 4/4
	// (messages/MOSDFailure.h).
	OSDFailureMessage uint16 = 72

	// OSDAliveMessage is sent: MOSDAlive with header 1/1, the class default 1/0
	// as Message::encode writes it.
	OSDAliveMessage uint16 = 73

	// OSDMarkMeDownMessage is sent and received: MOSDMarkMeDown with header 4/3
	// (messages/MOSDMarkMeDown.h); the MON's echo is received with exactly that
	// header.
	OSDMarkMeDownMessage uint16 = 74

	// OSDFullMessage is sent: MOSDFull with header 1/1, the class default 1/0 as
	// Message::encode writes it.
	OSDFullMessage uint16 = 75

	// MonGetPurgedSnapsMessage is sent: MMonGetPurgedSnaps with header 1/1, the
	// class default 1/0 as Message::encode writes it.
	MonGetPurgedSnapsMessage uint16 = 76

	// MonGetPurgedSnapsReplyMessage is received: MMonGetPurgedSnapsReply with
	// header 1/1 exactly, the class default 1/0 as Message::encode writes it.
	MonGetPurgedSnapsReplyMessage uint16 = 77

	// OSDPGTempMessage is sent: MOSDPGTemp with header 2/1
	// (messages/MOSDPGTemp.h).
	OSDPGTempMessage uint16 = 78

	// OSDBeaconMessage is sent: MOSDBeacon with header 3/1
	// (messages/MOSDBeacon.h).
	OSDBeaconMessage uint16 = 79

	// OSDPGCreatedMessage is sent: MOSDPGCreated with header 1/1, the class
	// default 1/0 as Message::encode writes it.
	OSDPGCreatedMessage uint16 = 116

	// OSDPGCreate2Message is received: MOSDPGCreate2 with header 2/1 exactly
	// (messages/MOSDPGCreate2.h).
	OSDPGCreate2Message uint16 = 120

	// OSDScrub2Message is received: MOSDScrub2 with header 1/1 exactly
	// (messages/MOSDScrub2.h).
	OSDScrub2Message uint16 = 121

	// OSDPGReadyToMergeMessage is sent: MOSDPGReadyToMerge with header 1/1, the
	// class default 1/0 as Message::encode writes it.
	OSDPGReadyToMergeMessage uint16 = 122

	// OSDMarkMeDeadMessage is sent: MOSDMarkMeDead with header 1/1
	// (messages/MOSDMarkMeDead.h).
	OSDMarkMeDeadMessage uint16 = 123

	// OSDForceRecoveryMessage is received: MOSDForceRecovery with header 2/2
	// exactly; the 1/1 form a pinned MON writes only to a session without
	// SERVER_MIMIC is refused (messages/MOSDForceRecovery.h).
	OSDForceRecoveryMessage uint16 = 151
)

// Structure versions of the raw nested structures, from
// ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc: OSDSuperblock 11/5,
// pg_history_t 10/4, PastIntervals 1/1, osd_stat_t 14/2, pg_stat_t 30/22 and
// store_statfs_t 1/1. A raw structure is admitted when its compat is at most
// the pinned version, as a pinned DECODE_START admits it.
const (
	superblockVersion    = 11
	pgHistoryVersion     = 10
	pastIntervalsVersion = 1
	osdStatVersion       = 14
	pgStatVersion        = 30
	storeStatfsVersion   = 1
)

// ErrOSDControlContent reports consumer-supplied OSD control content that
// cannot be encoded as the pinned encoder would: a malformed raw structure,
// keys out of map order or a frame over the limit.
var ErrOSDControlContent = errors.New("ceph messenger: invalid OSD control message content")

// SPGID is an spg_t (structure 1/1): a pg_t and an erasure-code shard, -1
// (NO_SHARD) for a replicated PG.
type SPGID struct {
	PG    PGID
	Shard int8
}

// PGTempEntry is one MOSDPGTemp pg_temp entry: the requested acting set.
type PGTempEntry struct {
	PG   PGID
	OSDs []int32
}

// OSDBoot is MOSDBoot 7/7 (messages/MOSDBoot.h). Superblock is a complete
// OSDSuperblock structure. OSDFeatures is the consumer's feature claim,
// carried unchanged.
type OSDBoot struct {
	PaxosVersion                            uint64
	Superblock                              []byte
	HBBackAddrs, ClusterAddrs, HBFrontAddrs []Address
	BootEpoch                               uint32
	Metadata                                map[string]string
	OSDFeatures                             uint64
}

// OSDAlive is MOSDAlive 1/1: the up_thru wanted.
type OSDAlive struct {
	PaxosVersion uint64
	Want         uint32
}

// OSDFailure flags (MOSDFailure.h).
const (
	OSDFailureAlive     uint8 = 0
	OSDFailureFailed    uint8 = 1
	OSDFailureImmediate uint8 = 2
)

// OSDFailure is MOSDFailure 4/4.
type OSDFailure struct {
	PaxosVersion uint64
	FSID         [16]byte
	TargetOSD    int32
	TargetAddrs  []Address
	Epoch        uint32
	Flags        uint8
	FailedFor    int32
}

// OSDMarkMeDown is MOSDMarkMeDown 4/3, sent by an OSD and echoed by the MON
// when RequestAck is set.
type OSDMarkMeDown struct {
	PaxosVersion            uint64
	FSID                    [16]byte
	TargetOSD               int32
	TargetAddrs             []Address
	Epoch                   uint32
	RequestAck, DownAndDead bool
}

// OSDMarkMeDead is MOSDMarkMeDead 1/1.
type OSDMarkMeDead struct {
	PaxosVersion uint64
	FSID         [16]byte
	TargetOSD    int32
	Epoch        uint32
}

// OSDFull is MOSDFull 1/1: the map epoch and the requested CEPH_OSD_FULL,
// BACKFILLFULL and NEARFULL state bits.
type OSDFull struct {
	PaxosVersion uint64
	MapEpoch     uint32
	State        uint32
}

// OSDBeacon is MOSDBeacon 3/1.
type OSDBeacon struct {
	PaxosVersion         uint64
	PGs                  []PGID
	MinLastEpochClean    uint32
	LastPurgedSnapsScrub UTime
	ReportInterval       int32
}

// OSDPGTemp is MOSDPGTemp 2/1; PGTemp is in ascending pg_t order.
type OSDPGTemp struct {
	PaxosVersion uint64
	MapEpoch     uint32
	PGTemp       []PGTempEntry
	Forced       bool
}

// OSDPGCreated is MOSDPGCreated 1/1.
type OSDPGCreated struct {
	PaxosVersion uint64
	PG           PGID
}

// OSDPGReadyToMerge is MOSDPGReadyToMerge 1/1.
type OSDPGReadyToMerge struct {
	PaxosVersion                     uint64
	PG                               PGID
	SourceVersion, TargetVersion     EVersion
	LastEpochStarted, LastEpochClean uint32
	Ready                            bool
}

// MonGetPurgedSnaps is MMonGetPurgedSnaps 1/1: an inclusive epoch range.
type MonGetPurgedSnaps struct {
	PaxosVersion uint64
	Start, Last  uint32
}

// PurgedSnapsPool is one pool's purged snapshot intervals of one epoch.
type PurgedSnapsPool struct {
	Pool  int64
	Snaps []SnapInterval
}

// PurgedSnapsEpoch is the purged snapshots of one epoch.
type PurgedSnapsEpoch struct {
	Epoch uint32
	Pools []PurgedSnapsPool
}

// MonGetPurgedSnapsReply is a received MMonGetPurgedSnapsReply 1/1.
type MonGetPurgedSnapsReply struct {
	PaxosVersion uint64
	Start, Last  uint32
	Epochs       []PurgedSnapsEpoch
}

// PGCreate is one MOSDPGCreate2 pgs entry: the creation epoch and stamp.
type PGCreate struct {
	PG    SPGID
	Epoch uint32
	Stamp UTime
}

// PGCreateExtra is one MOSDPGCreate2 pg_extra entry: complete pg_history_t
// and PastIntervals structures.
type PGCreateExtra struct {
	PG                     SPGID
	History, PastIntervals []byte
}

// OSDPGCreate2 is a received MOSDPGCreate2 2/1 (not a Paxos message).
type OSDPGCreate2 struct {
	Epoch uint32
	PGs   []PGCreate
	Extra []PGCreateExtra
}

// OSDScrub2 is a received MOSDScrub2 1/1.
type OSDScrub2 struct {
	FSID         [16]byte
	Epoch        uint32
	PGs          []SPGID
	Repair, Deep bool
}

// OSDForceRecovery is a received MOSDForceRecovery 2/2. The 1/1 form, which
// carries pg_t values, is written only to a session without SERVER_MIMIC,
// which the OSD role always negotiates; it is refused.
type OSDForceRecovery struct {
	FSID    [16]byte
	PGs     []SPGID
	Options uint8
}

// RawPGStat is one MPGStats pg_stat entry: a complete pg_stat_t structure.
type RawPGStat struct {
	PG   PGID
	Stat []byte
}

// RawPoolStatfs is one MPGStats pool_stat entry: a complete store_statfs_t.
type RawPoolStatfs struct {
	Pool   int64
	Statfs []byte
}

// PGStatsData is MPGStats 2/1 built from consumer-supplied raw osd_stat_t,
// pg_stat_t and store_statfs_t structures, encoded by the consumer for the
// MGR session's features. PGs and PoolStats are in ascending key order.
type PGStatsData struct {
	PaxosVersion uint64
	FSID         [16]byte
	OSDStat      []byte
	PGs          []RawPGStat
	Epoch        uint32
	PoolStats    []RawPoolStatfs
}

const maxOSDControlEntries = 1 << 20

func paxosPrefix(e *wire.Encoder, version uint64) { e.U64(version); e.U16(0xffff); e.U64(0) }

func encodePGID(e *wire.Encoder, pg PGID) { e.U8(1); e.U64(pg.Pool); e.U32(pg.Seed); e.U32(0xffffffff) }

func encodeSPGID(e *wire.Encoder, pg SPGID) {
	inner := wire.Encoder{}
	encodePGID(&inner, pg.PG)
	inner.U8(uint8(pg.Shard))
	e.Struct(1, 1, inner.Data)
}

func decodeSPGID(d *wire.Decoder) SPGID {
	v, p := d.Struct(1)
	pg := SPGID{PG: decodePGID(p), Shard: int8(p.U8())}
	end(d, v, 1, p)
	return pg
}

func encodeEVersion(e *wire.Encoder, v EVersion) { e.U64(v.Version); e.U32(v.Epoch) }
func encodeUTime(e *wire.Encoder, t UTime)       { e.U32(t.Seconds); e.U32(t.Nanoseconds) }

func comparePGID(a, b PGID) int {
	return cmp.Or(cmp.Compare(a.Pool, b.Pool), cmp.Compare(a.Seed, b.Seed))
}

func compareSPGID(a, b SPGID) int {
	return cmp.Or(comparePGID(a.PG, b.PG), cmp.Compare(a.Shard, b.Shard))
}

// ascending reports whether keys are strictly ascending, as a std::map
// encodes them.
func ascending[T any](items []T, compare func(a, b T) int) bool {
	for i := 1; i < len(items); i++ {
		if compare(items[i-1], items[i]) >= 0 {
			return false
		}
	}
	return true
}

func encodeSortedStringMap(e *wire.Encoder, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	e.U32(uint32(len(keys)))
	for _, k := range keys {
		e.String(k)
		e.String(m[k])
	}
}

func checkAddresses(what string, addrs []Address) error {
	if len(addrs) > maxOSDControlEntries {
		return fmt.Errorf("%w: %s has too many addresses", ErrOSDControlContent, what)
	}
	return nil
}

func osdControl(typ, version, compat uint16, e *wire.Encoder, limit uint32) (MessageData, error) {
	if uint64(len(e.Data)) > uint64(limit) {
		return MessageData{}, fmt.Errorf("%w: %w", ErrOSDControlContent, wire.ErrLimit)
	}
	return MessageData{Type: typ, Version: version, CompatVersion: compat, Priority: 127, Front: e.Data}, nil
}

// EncodeOSDBoot builds MOSDBoot 7/7.
func EncodeOSDBoot(b OSDBoot, limit uint32) (MessageData, error) {
	if !checkRawStructure(b.Superblock, superblockVersion) {
		return MessageData{}, fmt.Errorf("%w: superblock is not one OSDSuperblock structure", ErrOSDControlContent)
	}
	if err := errors.Join(checkAddresses("hb_back_addrs", b.HBBackAddrs), checkAddresses("cluster_addrs", b.ClusterAddrs), checkAddresses("hb_front_addrs", b.HBFrontAddrs)); err != nil {
		return MessageData{}, err
	}
	e := wire.Encoder{}
	paxosPrefix(&e, b.PaxosVersion)
	e.Raw(b.Superblock)
	EncodeAddresses(&e, b.HBBackAddrs)
	EncodeAddresses(&e, b.ClusterAddrs)
	e.U32(b.BootEpoch)
	EncodeAddresses(&e, b.HBFrontAddrs)
	encodeSortedStringMap(&e, b.Metadata)
	e.U64(b.OSDFeatures)
	return osdControl(OSDBootMessage, 7, 7, &e, limit)
}

// EncodeOSDAlive builds MOSDAlive 1/1.
func EncodeOSDAlive(a OSDAlive, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	paxosPrefix(&e, a.PaxosVersion)
	e.U32(a.Want)
	return osdControl(OSDAliveMessage, 1, 1, &e, limit)
}

// EncodeOSDFailure builds MOSDFailure 4/4.
func EncodeOSDFailure(f OSDFailure, limit uint32) (MessageData, error) {
	if err := checkAddresses("target_addrs", f.TargetAddrs); err != nil {
		return MessageData{}, err
	}
	e := wire.Encoder{}
	paxosPrefix(&e, f.PaxosVersion)
	e.Raw(f.FSID[:])
	e.U32(uint32(f.TargetOSD))
	EncodeAddresses(&e, f.TargetAddrs)
	e.U32(f.Epoch)
	e.U8(f.Flags)
	e.U32(uint32(f.FailedFor))
	return osdControl(OSDFailureMessage, 4, 4, &e, limit)
}

// EncodeOSDMarkMeDown builds MOSDMarkMeDown 4/3.
func EncodeOSDMarkMeDown(m OSDMarkMeDown, limit uint32) (MessageData, error) {
	if err := checkAddresses("target_addrs", m.TargetAddrs); err != nil {
		return MessageData{}, err
	}
	e := wire.Encoder{}
	paxosPrefix(&e, m.PaxosVersion)
	e.Raw(m.FSID[:])
	e.U32(uint32(m.TargetOSD))
	EncodeAddresses(&e, m.TargetAddrs)
	e.U32(m.Epoch)
	encodeBool(&e, m.RequestAck)
	encodeBool(&e, m.DownAndDead)
	return osdControl(OSDMarkMeDownMessage, 4, 3, &e, limit)
}

// EncodeOSDMarkMeDead builds MOSDMarkMeDead 1/1.
func EncodeOSDMarkMeDead(m OSDMarkMeDead, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	paxosPrefix(&e, m.PaxosVersion)
	e.Raw(m.FSID[:])
	e.U32(uint32(m.TargetOSD))
	e.U32(m.Epoch)
	return osdControl(OSDMarkMeDeadMessage, 1, 1, &e, limit)
}

// EncodeOSDFull builds MOSDFull 1/1.
func EncodeOSDFull(f OSDFull, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	paxosPrefix(&e, f.PaxosVersion)
	e.U32(f.MapEpoch)
	e.U32(f.State)
	return osdControl(OSDFullMessage, 1, 1, &e, limit)
}

// EncodeOSDBeacon builds MOSDBeacon 3/1. PGs is a vector: order and
// repetition are the consumer's.
func EncodeOSDBeacon(b OSDBeacon, limit uint32) (MessageData, error) {
	if len(b.PGs) > maxOSDControlEntries {
		return MessageData{}, fmt.Errorf("%w: too many beacon PGs", ErrOSDControlContent)
	}
	e := wire.Encoder{}
	paxosPrefix(&e, b.PaxosVersion)
	e.U32(uint32(len(b.PGs)))
	for _, pg := range b.PGs {
		encodePGID(&e, pg)
	}
	e.U32(b.MinLastEpochClean)
	encodeUTime(&e, b.LastPurgedSnapsScrub)
	e.U32(uint32(b.ReportInterval))
	return osdControl(OSDBeaconMessage, 3, 1, &e, limit)
}

// EncodeOSDPGTemp builds MOSDPGTemp 2/1.
func EncodeOSDPGTemp(t OSDPGTemp, limit uint32) (MessageData, error) {
	if len(t.PGTemp) > maxOSDControlEntries || !ascending(t.PGTemp, func(a, b PGTempEntry) int { return comparePGID(a.PG, b.PG) }) {
		return MessageData{}, fmt.Errorf("%w: pg_temp keys are not strictly ascending", ErrOSDControlContent)
	}
	e := wire.Encoder{}
	paxosPrefix(&e, t.PaxosVersion)
	e.U32(t.MapEpoch)
	e.U32(uint32(len(t.PGTemp)))
	for _, entry := range t.PGTemp {
		encodePGID(&e, entry.PG)
		e.U32(uint32(len(entry.OSDs)))
		for _, osd := range entry.OSDs {
			e.U32(uint32(osd))
		}
	}
	encodeBool(&e, t.Forced)
	return osdControl(OSDPGTempMessage, 2, 1, &e, limit)
}

// EncodeOSDPGCreated builds MOSDPGCreated 1/1.
func EncodeOSDPGCreated(c OSDPGCreated, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	paxosPrefix(&e, c.PaxosVersion)
	encodePGID(&e, c.PG)
	return osdControl(OSDPGCreatedMessage, 1, 1, &e, limit)
}

// EncodeOSDPGReadyToMerge builds MOSDPGReadyToMerge 1/1.
func EncodeOSDPGReadyToMerge(r OSDPGReadyToMerge, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	paxosPrefix(&e, r.PaxosVersion)
	encodePGID(&e, r.PG)
	encodeEVersion(&e, r.SourceVersion)
	encodeEVersion(&e, r.TargetVersion)
	e.U32(r.LastEpochStarted)
	e.U32(r.LastEpochClean)
	encodeBool(&e, r.Ready)
	return osdControl(OSDPGReadyToMergeMessage, 1, 1, &e, limit)
}

// EncodeMonGetPurgedSnaps builds MMonGetPurgedSnaps 1/1.
func EncodeMonGetPurgedSnaps(g MonGetPurgedSnaps, limit uint32) (MessageData, error) {
	e := wire.Encoder{}
	paxosPrefix(&e, g.PaxosVersion)
	e.U32(g.Start)
	e.U32(g.Last)
	return osdControl(MonGetPurgedSnapsMessage, 1, 1, &e, limit)
}

// EncodePGStatsRaw builds MPGStats 2/1 (messages/MPGStats.h) with the
// encoded zero utime_t the pinned encoder writes. Each raw structure must be
// one complete structure of its type's admitted header.
func EncodePGStatsRaw(s PGStatsData, limit uint32) (MessageData, error) {
	if !checkRawStructure(s.OSDStat, osdStatVersion) {
		return MessageData{}, fmt.Errorf("%w: osd_stat is not one osd_stat_t structure", ErrOSDControlContent)
	}
	if len(s.PGs) > maxOSDControlEntries || !ascending(s.PGs, func(a, b RawPGStat) int { return comparePGID(a.PG, b.PG) }) {
		return MessageData{}, fmt.Errorf("%w: pg_stat keys are not strictly ascending", ErrOSDControlContent)
	}
	if len(s.PoolStats) > maxOSDControlEntries || !ascending(s.PoolStats, func(a, b RawPoolStatfs) int { return cmp.Compare(a.Pool, b.Pool) }) {
		return MessageData{}, fmt.Errorf("%w: pool_stat keys are not strictly ascending", ErrOSDControlContent)
	}
	e := wire.Encoder{}
	paxosPrefix(&e, s.PaxosVersion)
	e.Raw(s.FSID[:])
	e.Raw(s.OSDStat)
	e.U32(uint32(len(s.PGs)))
	for _, pg := range s.PGs {
		if !checkRawStructure(pg.Stat, pgStatVersion) {
			return MessageData{}, fmt.Errorf("%w: a pg_stat is not one pg_stat_t structure", ErrOSDControlContent)
		}
		encodePGID(&e, pg.PG)
		e.Raw(pg.Stat)
	}
	e.U32(s.Epoch)
	encodeUTime(&e, UTime{})
	e.U32(uint32(len(s.PoolStats)))
	for _, pool := range s.PoolStats {
		if !checkRawStructure(pool.Statfs, storeStatfsVersion) {
			return MessageData{}, fmt.Errorf("%w: a pool_stat is not one store_statfs_t structure", ErrOSDControlContent)
		}
		e.U64(uint64(pool.Pool))
		e.Raw(pool.Statfs)
	}
	return osdControl(PGStatsMessage, 2, 1, &e, limit)
}

// exactDecoder admits exactly one header version and compat, an empty
// middle and data segment, and a front within limit.
func exactDecoder(m MessageData, typ, version, compat uint16, limit uint32) (*wire.Decoder, error) {
	if m.Type != typ || len(m.Middle) != 0 || len(m.Data) != 0 {
		return nil, ErrFrame
	}
	if m.Version != version || m.CompatVersion != compat {
		return nil, fmt.Errorf("%w: header %d/%d, admitted %d/%d", wire.ErrVersion, m.Version, m.CompatVersion, version, compat)
	}
	if uint64(len(m.Front)) > uint64(limit) {
		return nil, wire.ErrLimit
	}
	return wire.NewDecoderLimit(m.Front, limit), nil
}

func decodePaxos(d *wire.Decoder) uint64 {
	version := d.U64()
	d.U16() // deprecated_session_mon
	d.U64() // deprecated_session_mon_tid
	return version
}

// DecodeOSDMarkMeDown reads MOSDMarkMeDown 4/3, as a MON echoes it.
func DecodeOSDMarkMeDown(m MessageData, limit uint32) (r OSDMarkMeDown, err error) {
	defer wrapDecode("mark-me-down", &err)
	d, err := exactDecoder(m, OSDMarkMeDownMessage, 4, 3, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = decodePaxos(d)
	copy(r.FSID[:], d.Raw(16))
	r.TargetOSD = int32(d.U32())
	r.TargetAddrs = DecodeAddresses(d)
	r.Epoch = d.U32()
	r.RequestAck, r.DownAndDead = d.Bool(), d.Bool()
	if err := d.Done(); err != nil {
		return OSDMarkMeDown{}, err
	}
	return r, nil
}

// DecodeMonGetPurgedSnapsReply reads MMonGetPurgedSnapsReply 1/1. Epochs,
// pools and intervals are in their encoded (ascending key) order.
func DecodeMonGetPurgedSnapsReply(m MessageData, limit uint32) (r MonGetPurgedSnapsReply, err error) {
	defer wrapDecode("purged snapshots reply", &err)
	d, err := exactDecoder(m, MonGetPurgedSnapsReplyMessage, 1, 1, limit)
	if err != nil {
		return r, err
	}
	r.PaxosVersion = decodePaxos(d)
	r.Start, r.Last = d.U32(), d.U32()
	n := d.Count(8, maxOSDControlEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		epoch := PurgedSnapsEpoch{Epoch: d.U32()}
		pools := d.Count(12, maxOSDControlEntries)
		for j := 0; j < pools && d.Err() == nil; j++ {
			pool := PurgedSnapsPool{Pool: int64(d.U64())}
			intervals := d.Count(16, maxOSDControlEntries)
			for k := 0; k < intervals && d.Err() == nil; k++ {
				pool.Snaps = append(pool.Snaps, SnapInterval{Start: d.U64(), Length: d.U64()})
			}
			epoch.Pools = append(epoch.Pools, pool)
		}
		r.Epochs = append(r.Epochs, epoch)
	}
	if err := d.Done(); err != nil {
		return MonGetPurgedSnapsReply{}, err
	}
	return r, nil
}

// DecodeOSDPGCreate2 reads MOSDPGCreate2 2/1.
func DecodeOSDPGCreate2(m MessageData, limit uint32) (c OSDPGCreate2, err error) {
	defer wrapDecode("PG create", &err)
	d, err := exactDecoder(m, OSDPGCreate2Message, 2, 1, limit)
	if err != nil {
		return c, err
	}
	c.Epoch = d.U32()
	n := d.Count(6+17+1+12, maxOSDControlEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		c.PGs = append(c.PGs, PGCreate{PG: decodeSPGID(d), Epoch: d.U32(), Stamp: decodeUTime(d)})
	}
	n = d.Count(6+17+1+12, maxOSDControlEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		c.Extra = append(c.Extra, PGCreateExtra{PG: decodeSPGID(d), History: rawStructure(d, pgHistoryVersion), PastIntervals: rawStructure(d, pastIntervalsVersion)})
	}
	if err := d.Done(); err != nil {
		return OSDPGCreate2{}, err
	}
	return c, nil
}

func decodeSPGIDs(d *wire.Decoder) []SPGID {
	n := d.Count(6+17+1, maxOSDControlEntries)
	out := make([]SPGID, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, decodeSPGID(d))
	}
	return out
}

// DecodeOSDScrub2 reads MOSDScrub2 1/1.
func DecodeOSDScrub2(m MessageData, limit uint32) (s OSDScrub2, err error) {
	defer wrapDecode("scrub request", &err)
	d, err := exactDecoder(m, OSDScrub2Message, 1, 1, limit)
	if err != nil {
		return s, err
	}
	copy(s.FSID[:], d.Raw(16))
	s.Epoch = d.U32()
	s.PGs = decodeSPGIDs(d)
	s.Repair, s.Deep = d.Bool(), d.Bool()
	if err := d.Done(); err != nil {
		return OSDScrub2{}, err
	}
	return s, nil
}

// DecodeOSDForceRecovery reads MOSDForceRecovery 2/2 and refuses the 1/1
// form.
func DecodeOSDForceRecovery(m MessageData, limit uint32) (f OSDForceRecovery, err error) {
	defer wrapDecode("force recovery request", &err)
	d, err := exactDecoder(m, OSDForceRecoveryMessage, 2, 2, limit)
	if err != nil {
		return f, err
	}
	copy(f.FSID[:], d.Raw(16))
	f.PGs = decodeSPGIDs(d)
	f.Options = d.U8()
	if err := d.Done(); err != nil {
		return OSDForceRecovery{}, err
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

// SubscribeItem is one MMonSubscribe entry (ceph_mon_subscribe_item): the
// map name, the first epoch wanted (0: the latest) and the flags
// (CEPH_SUBSCRIBE_ONETIME 1).
type SubscribeItem struct {
	What  string
	Start uint64
	Flags uint8
}

// SubscribeItems builds MMonSubscribe 3/1 (messages/MMonSubscribe.h) for
// exactly items, written in std::map key order, and the hostname. The MON
// updates only the named subscriptions of the session (Monitor::
// handle_subscribe). Names must be nonempty and distinct.
func SubscribeItems(items []SubscribeItem, hostname string) (MessageData, error) {
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, func(a, b SubscribeItem) int { return cmp.Compare(a.What, b.What) })
	for i, item := range sorted {
		if item.What == "" || (i > 0 && sorted[i-1].What == item.What) {
			return MessageData{}, fmt.Errorf("%w: subscription names must be nonempty and distinct", ErrOSDControlContent)
		}
	}
	e := wire.Encoder{}
	e.U32(uint32(len(sorted)))
	for _, item := range sorted {
		e.String(item.What)
		e.U64(item.Start)
		e.U8(item.Flags)
	}
	e.String(hostname)
	return MessageData{Type: SubscribeMessage, Version: 3, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}
