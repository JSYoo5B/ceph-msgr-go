package mgr

import (
	"cmp"
	"encoding/binary"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MPGStats (ceph/ceph/blob/v20.2.4/src/messages/MPGStats.h): the Paxos
// service prefix, the FSID, the sender's osd_stat_t, a map of pg_t to
// pg_stat_t, the OSD's map epoch, an encoded zero utime_t and (v2+) a map of
// pool ID to store_statfs_t. The nested encoders are
// ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc (osd_stat_t 14/2, pg_stat_t
// 30/22, object_stat_collection_t 2/2, object_stat_sum_t 20/14,
// objectstore_perf_stat_t 2/2, pg_shard_t 1/1), osd_types.h
// (store_statfs_t 1/1, pg_t) and ceph/ceph/blob/v20.2.4/src/common/histogram.cc
// (pow2_hist_t 1/1). Every field the pinned decoders read is returned; no
// statistic is computed, summed or interpreted. Native DaemonServer replies
// nothing to MPGStats.
//
// Structure versions: a Tentacle OSD sends osd_stat_t 14, pg_stat_t 30 and
// object_stat_sum_t 20. Both osd_stat_t and pg_stat_t allow compatible
// tails. Ceph v21.2.2 src/osd/osd_types.cc appends last_degraded to
// pg_stat_t 31/22. Decode the v30 prefix and skip that field. Older structures,
// which only releases before Tentacle produce, are refused, except
// objectstore_perf_stat_t version 1, which a Tentacle OSD always sends:
// version 2 needs OS_PERF_STAT_NS, which Tentacle's CEPH_FEATURES_ALL does
// not contain. Its millisecond latencies are converted to nanoseconds as
// native decode does, so a version-1 value is a whole number of
// milliseconds. object_stat_sum_t is read only at version 20, the in-memory
// layout native little-endian decode copies; another version is refused.

// objectStatSumSize is sizeof(object_stat_sum_t): 36 int64 and 4 int32.
const objectStatSumSize = 36*8 + 4*4

const maxPGStatEntries = 1 << 20

func decodeInt32s(d *wire.Decoder) []int32 {
	n := d.Count(4, maxPGStatEntries)
	out := make([]int32, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		out = append(out, int32(d.U32()))
	}
	return out
}

func decodePGShard(d *wire.Decoder) ceph.PGShard {
	v, p := d.Struct(1)
	s := ceph.PGShard{OSD: int32(p.U32()), Shard: int8(p.U8())}
	codec.End(d, v, 1, p)
	return s
}

func decodeStoreStatfs(d *wire.Decoder) ceph.StoreStatfs {
	v, p := d.Struct(1)
	s := ceph.StoreStatfs{Total: p.U64(), Available: p.U64(), InternallyReserved: p.U64()}
	for _, f := range []*int64{&s.Allocated, &s.DataStored, &s.DataCompressed, &s.DataCompressedAllocated, &s.DataCompressedOriginal, &s.OmapAllocated, &s.InternalMetadata} {
		*f = int64(p.U64())
	}
	codec.End(d, v, 1, p)
	return s
}

// atLeast refuses a structure older than the Tentacle version.
func atLeast(d *wire.Decoder, what string, version, minimum uint8) {
	if d.Err() == nil && version < minimum {
		d.Fail(fmt.Errorf("%w: %s version %d is older than Tentacle's %d", wire.ErrVersion, what, version, minimum))
	}
}

func decodeObjectStatSum(d *wire.Decoder) ceph.ObjectStatSum {
	v, p := d.Struct(20)
	if d.Err() == nil && v != 20 {
		d.Fail(fmt.Errorf("%w: object_stat_sum_t version %d (only 20 is read)", wire.ErrVersion, v))
	}
	var s ceph.ObjectStatSum
	raw := p.Raw(objectStatSumSize)
	if raw != nil {
		i64 := func(i int) int64 { return int64(binary.LittleEndian.Uint64(raw[i*8:])) }
		fields := []*int64{&s.NumBytes, &s.NumObjects, &s.NumObjectClones, &s.NumObjectCopies,
			&s.NumObjectsMissingOnPrimary, &s.NumObjectsDegraded, &s.NumObjectsUnfound,
			&s.NumRead, &s.NumReadKB, &s.NumWrite, &s.NumWriteKB, &s.NumScrubErrors,
			&s.NumObjectsRecovered, &s.NumBytesRecovered, &s.NumKeysRecovered,
			&s.NumShallowScrubErrors, &s.NumDeepScrubErrors, &s.NumObjectsDirty, &s.NumWhiteouts,
			&s.NumObjectsOmap, &s.NumObjectsHitSetArchive, &s.NumObjectsMisplaced,
			&s.NumBytesHitSetArchive, &s.NumFlush, &s.NumFlushKB, &s.NumEvict, &s.NumEvictKB, &s.NumPromote}
		for i, f := range fields {
			*f = i64(i)
		}
		off := len(fields) * 8
		for i, f := range []*int32{&s.NumFlushModeHigh, &s.NumFlushModeLow, &s.NumEvictModeSome, &s.NumEvictModeFull} {
			*f = int32(binary.LittleEndian.Uint32(raw[off+4*i:]))
		}
		off += 16
		for i, f := range []*int64{&s.NumObjectsPinned, &s.NumObjectsMissing, &s.NumLegacySnapsets, &s.NumLargeOmapObjects,
			&s.NumObjectsManifest, &s.NumOmapBytes, &s.NumOmapKeys, &s.NumObjectsRepaired} {
			*f = int64(binary.LittleEndian.Uint64(raw[off+8*i:]))
		}
	}
	codec.End(d, v, 20, p)
	return s
}

func decodeObjectStatCollection(d *wire.Decoder) ceph.ObjectStatSum {
	v, p := d.Struct(2)
	atLeast(d, "object_stat_collection_t", v, 2)
	sum := decodeObjectStatSum(p)
	// The legacy per-category map<string, object_stat_sum_t>: Tentacle
	// encodes it empty; a nonempty one is read and dropped, as native does.
	n := p.Count(10, codec.MaxMgrMapEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		_ = p.String()
		decodeObjectStatSum(p)
	}
	codec.End(d, v, 2, p)
	return sum
}

func decodePGStat(d *wire.Decoder) cephmgr.PGStat {
	v, p := d.Struct(osd.PGStatVersion)
	atLeast(d, "pg_stat_t", v, osd.PGStatVersion)
	s := cephmgr.PGStat{StructVersion: v}
	s.Version = osd.DecodeEVersion(p)
	s.ReportedSeq, s.ReportedEpoch = p.U64(), p.U32()
	low := p.U32()
	s.LogStart, s.OnDiskLogStart = osd.DecodeEVersion(p), osd.DecodeEVersion(p)
	s.Created, s.LastEpochClean = p.U32(), p.U32()
	s.Parent = osd.DecodePGID(p)
	s.ParentSplitBits = p.U32()
	s.LastScrub, s.LastScrubStamp = osd.DecodeEVersion(p), codec.DecodeUTime(p)
	s.Sum = decodeObjectStatCollection(p)
	s.LogSize, s.OnDiskLogSize = int64(p.U64()), int64(p.U64())
	s.Up, s.Acting = decodeInt32s(p), decodeInt32s(p)
	s.LastFresh, s.LastChange, s.LastActive, s.LastClean, s.LastUnstale = codec.DecodeUTime(p), codec.DecodeUTime(p), codec.DecodeUTime(p), codec.DecodeUTime(p), codec.DecodeUTime(p)
	s.MappingEpoch = p.U32()
	s.LastDeepScrub, s.LastDeepScrubStamp = osd.DecodeEVersion(p), codec.DecodeUTime(p)
	s.StatsInvalid = p.Bool()
	s.LastCleanScrubStamp, s.LastBecameActive = codec.DecodeUTime(p), codec.DecodeUTime(p)
	s.DirtyStatsInvalid = p.Bool()
	s.UpPrimary, s.ActingPrimary = int32(p.U32()), int32(p.U32())
	s.OmapStatsInvalid, s.HitSetStatsInvalid = p.Bool(), p.Bool()
	s.BlockedBy = decodeInt32s(p)
	s.LastUndegraded, s.LastFullsized = codec.DecodeUTime(p), codec.DecodeUTime(p)
	s.HitSetBytesStatsInvalid = p.Bool()
	s.LastPeered, s.LastBecamePeered = codec.DecodeUTime(p), codec.DecodeUTime(p)
	s.PinStatsInvalid = p.Bool()
	s.SnapTrimQueueLen = p.U32()
	s.State = uint64(low) | uint64(p.U32())<<32
	n := p.Count(16, maxPGStatEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.PurgedSnaps = append(s.PurgedSnaps, ceph.SnapInterval{Start: p.U64(), Length: p.U64()})
	}
	s.ManifestStatsInvalid = p.Bool()
	n = p.Count(11, maxPGStatEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.AvailNoMissing = append(s.AvailNoMissing, decodePGShard(p))
	}
	n = p.Count(8, maxPGStatEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		var c cephmgr.PGLocationCount
		shards := p.Count(11, maxPGStatEntries)
		for j := 0; j < shards && p.Err() == nil; j++ {
			c.Shards = append(c.Shards, decodePGShard(p))
		}
		c.Count = int32(p.U32())
		s.ObjectLocationCounts = append(s.ObjectLocationCounts, c)
	}
	s.LastScrubDuration = int32(p.U32())
	s.ScrubScheduledAt = codec.DecodeUTime(p)
	s.ScrubDurationSeconds = int32(p.U32())
	s.ScrubSchedStatus = p.U16()
	s.ScrubActive, s.ScrubDeep, s.ScrubPeriodic = p.Bool(), p.Bool(), p.Bool()
	s.ObjectsScrubbed = int64(p.U64())
	s.ScrubDuration = codec.DecodeFloat64(p)
	s.ObjectsTrimmed = int64(p.U64())
	s.SnapTrimDuration = codec.DecodeFloat64(p)
	s.LogDupsSize = int64(p.U64())
	s.ScrubOSDToRespond = p.U16()
	s.ScrubOrdinalOfRequestedReplica, s.ScrubNumToReserve = p.U8(), p.U8()
	codec.End(d, v, osd.PGStatVersion, p)
	return s
}

func decodeOSDStat(d *wire.Decoder) cephmgr.OSDStat {
	v, p := d.Struct(14)
	atLeast(d, "osd_stat_t", v, 14)
	s := cephmgr.OSDStat{StructVersion: v}
	s.KB, s.KBUsed, s.KBAvail = int64(p.U64()), int64(p.U64()), int64(p.U64())
	s.SnapTrimQueueLen, s.NumSnapTrimming = int32(p.U32()), int32(p.U32())
	s.HBPeers, s.NumHBOut = decodeInt32s(p), decodeInt32s(p)
	hv, hist := p.Struct(1)
	s.OpQueueAgeHist = decodeInt32s(hist)
	codec.End(p, hv, 1, hist)
	pv, perf := p.Struct(2)
	s.PerfStatVersion = pv
	if pv >= 2 {
		s.CommitLatencyNS, s.ApplyLatencyNS = perf.U64(), perf.U64()
	} else {
		s.CommitLatencyNS, s.ApplyLatencyNS = uint64(perf.U32())*1_000_000, uint64(perf.U32())*1_000_000
	}
	codec.End(p, pv, 2, perf)
	s.UpFrom, s.Seq, s.NumPGs = p.U32(), p.U64(), p.U32()
	s.KBUsedData, s.KBUsedOmap, s.KBUsedMeta = int64(p.U64()), int64(p.U64()), int64(p.U64())
	s.Statfs = decodeStoreStatfs(p)
	n := p.Count(8, codec.MaxMgrMapEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.Alerts = append(s.Alerts, cephmgr.OSDAlerts{Index: int32(p.U32()), Alerts: codec.DecodeSortedStringMap(p, codec.MaxMgrMapEntries, nil)})
	}
	s.NumShardsRepaired = p.U64()
	s.NumOSDs, s.NumPerPoolOSDs, s.NumPerPoolOmapOSDs = p.U32(), p.U32(), p.U32()
	count := int32(p.U32())
	if p.Err() == nil && (count < 0 || int64(count)*88 > int64(p.Remaining())) {
		p.Fail(wire.ErrLimit)
	}
	for i := int32(0); i < count && p.Err() == nil; i++ {
		t := cephmgr.OSDPingTime{OSD: int32(p.U32()), LastUpdate: p.U32()}
		for _, a := range []*[3]uint32{&t.BackPing, &t.BackMin, &t.BackMax} {
			a[0], a[1], a[2] = p.U32(), p.U32(), p.U32()
		}
		t.BackLast = p.U32()
		for _, a := range []*[3]uint32{&t.FrontPing, &t.FrontMin, &t.FrontMax} {
			a[0], a[1], a[2] = p.U32(), p.U32(), p.U32()
		}
		t.FrontLast = p.U32()
		s.PingTimes = append(s.PingTimes, t)
	}
	codec.End(d, v, 14, p)
	return s
}

// DecodePGStats reads MPGStats header versions 1 and 2. The data segment
// carries nothing and must be empty. A legacy OSD's zero num_osds is
// returned as encoded (native decode raises it to 1).
func DecodePGStats(m message.Message, limit uint32) (s cephmgr.PGStats, err error) {
	defer codec.AbortDecode("PG statistics", &s, &err)
	d, err := codec.FrontDecoder(m, codec.Header{Type: ceph.PGStatsMessage, Version: 2, Compat: 1, Data: true}, limit)
	if err != nil {
		return s, err
	}
	if len(m.Data) != 0 {
		return s, message.ErrFrame
	}
	s.Version = m.Version
	s.PaxosVersion, s.PaxosSessionMon, s.PaxosSessionMonTID = d.U64(), int16(d.U16()), d.U64()
	copy(s.FSID[:], d.Raw(16))
	s.OSD = decodeOSDStat(d)
	n := d.Count(17+6, maxPGStatEntries)
	s.PGs = make([]cephmgr.PGStatEntry, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		pg := osd.DecodePGID(d)
		s.PGs = append(s.PGs, cephmgr.PGStatEntry{PG: pg, Stat: decodePGStat(d)})
	}
	s.Epoch = d.U32()
	s.Stamp = codec.DecodeUTime(d)
	if m.Version >= 2 {
		n := d.Count(8+6, maxPGStatEntries)
		for i := 0; i < n && d.Err() == nil; i++ {
			s.PoolStats = append(s.PoolStats, cephmgr.PoolStatfs{Pool: int64(d.U64()), Statfs: decodeStoreStatfs(d)})
		}
	}
	if err := d.Done(); err != nil {
		return cephmgr.PGStats{}, err
	}
	return s, nil
}

// Pinned structure versions of the raw MPGStats entries (osd/osd_types.cc):
// osd_stat_t 14/2 and store_statfs_t 1/1. A raw structure is admitted when
// its compat is at most the pinned version.
const (
	osdStatVersion     = 14
	storeStatfsVersion = 1
)

// EncodePGStatsRaw builds MPGStats 2/1 (messages/MPGStats.h) with the
// encoded zero utime_t the pinned encoder writes. Each raw structure must be
// one complete structure of its type's admitted header.
func EncodePGStatsRaw(s cephmgr.PGStatsData, limit uint32) (message.Message, error) {
	if !codec.CheckRawStructure(s.OSDStat, osdStatVersion) {
		return message.Message{}, fmt.Errorf("%w: osd_stat is not one osd_stat_t structure", cephosd.ErrOSDControlContent)
	}
	if len(s.PGs) > osd.MaxOSDControlEntries || !codec.Ascending(s.PGs, func(a, b cephmgr.RawPGStat) int { return osd.ComparePGID(a.PG, b.PG) }) {
		return message.Message{}, fmt.Errorf("%w: pg_stat keys are not strictly ascending", cephosd.ErrOSDControlContent)
	}
	if len(s.PoolStats) > osd.MaxOSDControlEntries || !codec.Ascending(s.PoolStats, func(a, b cephmgr.RawPoolStatfs) int { return cmp.Compare(a.Pool, b.Pool) }) {
		return message.Message{}, fmt.Errorf("%w: pool_stat keys are not strictly ascending", cephosd.ErrOSDControlContent)
	}
	// Check the aggregate raw size before building the front. OSDControl
	// checks the complete frame including keys and fixed fields.
	rawBytes := uint64(message.HeaderSize) + uint64(len(s.OSDStat))
	for _, pg := range s.PGs {
		rawBytes += uint64(len(pg.Stat))
	}
	for _, pool := range s.PoolStats {
		rawBytes += uint64(len(pool.Statfs))
	}
	if rawBytes > uint64(codec.Limit(limit)) {
		return message.Message{}, fmt.Errorf("%w: %w", cephosd.ErrOSDControlContent, wire.ErrLimit)
	}
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, s.PaxosVersion)
	e.Raw(s.FSID[:])
	e.Raw(s.OSDStat)
	e.U32(uint32(len(s.PGs)))
	for _, pg := range s.PGs {
		if !codec.CheckRawStructure(pg.Stat, osd.PGStatVersion) || pg.Stat[0] < osd.PGStatVersion {
			return message.Message{}, fmt.Errorf("%w: a pg_stat is not one pg_stat_t structure", cephosd.ErrOSDControlContent)
		}
		osd.EncodePGID(&e, pg.PG)
		e.Raw(pg.Stat)
	}
	e.U32(s.Epoch)
	codec.EncodeUTime(&e, ceph.UTime{})
	e.U32(uint32(len(s.PoolStats)))
	for _, pool := range s.PoolStats {
		if !codec.CheckRawStructure(pool.Statfs, storeStatfsVersion) {
			return message.Message{}, fmt.Errorf("%w: a pool_stat is not one store_statfs_t structure", cephosd.ErrOSDControlContent)
		}
		e.U64(uint64(pool.Pool))
		e.Raw(pool.Statfs)
	}
	return osd.OSDControl(codec.Header{Type: ceph.PGStatsMessage, Version: 2, Compat: 1, Priority: codec.MonPriorityDefault}, &e, limit)
}
