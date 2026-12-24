package mgr

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ObjectStatSum is object_stat_sum_t version 20, in its field order.
type ObjectStatSum struct {
	NumBytes, NumObjects, NumObjectClones, NumObjectCopies                        int64
	NumObjectsMissingOnPrimary, NumObjectsDegraded, NumObjectsUnfound             int64
	NumRead, NumReadKB, NumWrite, NumWriteKB, NumScrubErrors                      int64
	NumObjectsRecovered, NumBytesRecovered, NumKeysRecovered                      int64
	NumShallowScrubErrors, NumDeepScrubErrors, NumObjectsDirty, NumWhiteouts      int64
	NumObjectsOmap, NumObjectsHitSetArchive, NumObjectsMisplaced                  int64
	NumBytesHitSetArchive, NumFlush, NumFlushKB, NumEvict, NumEvictKB, NumPromote int64
	NumFlushModeHigh, NumFlushModeLow, NumEvictModeSome, NumEvictModeFull         int32
	NumObjectsPinned, NumObjectsMissing, NumLegacySnapsets, NumLargeOmapObjects   int64
	NumObjectsManifest, NumOmapBytes, NumOmapKeys, NumObjectsRepaired             int64
}

// PGLocationCount is one object_location_counts entry: a set of shards
// and its count.
type PGLocationCount struct {
	Shards []ceph.PGShard
	Count  int32
}

// PGStat exposes the version 30 fields of pg_stat_t. StructVersion reports
// the received version. Compatible tails, including last_degraded in version
// 31, are skipped. State is the 64-bit state (the two
// encoded halves joined). The scrub schedule fields are pg_scrubbing_status_t's.
type PGStat struct {
	StructVersion                  uint8
	Version                        ceph.EVersion
	ReportedSeq                    uint64
	ReportedEpoch                  uint32
	State                          uint64
	LogStart, OnDiskLogStart       ceph.EVersion
	Created, LastEpochClean        uint32
	Parent                         ceph.PGID
	ParentSplitBits                uint32
	LastScrub                      ceph.EVersion
	LastScrubStamp                 ceph.UTime
	Sum                            ObjectStatSum
	LogSize, OnDiskLogSize         int64
	Up, Acting                     []int32
	LastFresh, LastChange          ceph.UTime
	LastActive, LastClean          ceph.UTime
	LastUnstale                    ceph.UTime
	MappingEpoch                   uint32
	LastDeepScrub                  ceph.EVersion
	LastDeepScrubStamp             ceph.UTime
	StatsInvalid                   bool
	LastCleanScrubStamp            ceph.UTime
	LastBecameActive               ceph.UTime
	DirtyStatsInvalid              bool
	UpPrimary, ActingPrimary       int32
	OmapStatsInvalid               bool
	HitSetStatsInvalid             bool
	BlockedBy                      []int32
	LastUndegraded, LastFullsized  ceph.UTime
	HitSetBytesStatsInvalid        bool
	LastPeered, LastBecamePeered   ceph.UTime
	PinStatsInvalid                bool
	SnapTrimQueueLen               uint32
	PurgedSnaps                    []ceph.SnapInterval
	ManifestStatsInvalid           bool
	AvailNoMissing                 []ceph.PGShard
	ObjectLocationCounts           []PGLocationCount
	LastScrubDuration              int32
	ScrubScheduledAt               ceph.UTime
	ScrubDurationSeconds           int32
	ScrubSchedStatus               uint16
	ScrubActive, ScrubDeep         bool
	ScrubPeriodic                  bool
	ObjectsScrubbed                int64
	ScrubDuration                  float64
	ObjectsTrimmed                 int64
	SnapTrimDuration               float64
	LogDupsSize                    int64
	ScrubOSDToRespond              uint16
	ScrubOrdinalOfRequestedReplica uint8
	ScrubNumToReserve              uint8
}

// StoreStatfs is store_statfs_t.
type StoreStatfs struct {
	Total, Available, InternallyReserved uint64
	Allocated, DataStored                int64
	DataCompressed                       int64
	DataCompressedAllocated              int64
	DataCompressedOriginal               int64
	OmapAllocated, InternalMetadata      int64
}

// OSDAlerts is one os_alerts entry: an OSD-local index and its alert map.
type OSDAlerts struct {
	Index  int32
	Alerts map[string]string
}

// OSDPingTime is one hb_pingtime entry, in microseconds as encoded.
type OSDPingTime struct {
	OSD                           int32
	LastUpdate                    uint32
	BackPing, BackMin, BackMax    [3]uint32
	BackLast                      uint32
	FrontPing, FrontMin, FrontMax [3]uint32
	FrontLast                     uint32
}

// OSDStat is osd_stat_t version 14. KB, KBUsed, KBAvail, KBUsedData,
// KBUsedOmap and KBUsedMeta are the encoded compatibility fields; Statfs
// is the authoritative store_statfs_t. NumHBOut is the encoded legacy
// vector (always empty from Tentacle).
type OSDStat struct {
	StructVersion                      uint8
	KB, KBUsed, KBAvail                int64
	SnapTrimQueueLen, NumSnapTrimming  int32
	HBPeers                            []int32
	NumHBOut                           []int32
	OpQueueAgeHist                     []int32
	PerfStatVersion                    uint8
	CommitLatencyNS, ApplyLatencyNS    uint64
	UpFrom                             uint32
	Seq                                uint64
	NumPGs                             uint32
	KBUsedData, KBUsedOmap, KBUsedMeta int64
	Statfs                             StoreStatfs
	Alerts                             []OSDAlerts
	NumShardsRepaired                  uint64
	NumOSDs, NumPerPoolOSDs            uint32
	NumPerPoolOmapOSDs                 uint32
	PingTimes                          []OSDPingTime
}

// PGStatEntry is one pg_stat map entry.
type PGStatEntry struct {
	PG   ceph.PGID
	Stat PGStat
}

// PoolStatfs is one pool_stat map entry.
type PoolStatfs struct {
	Pool   int64
	Statfs StoreStatfs
}

// PGStats is a received MPGStats. PGs and PoolStats are in the encoded
// (ascending key) order.
type PGStats struct {
	Version            uint16
	PaxosVersion       uint64
	PaxosSessionMon    int16
	PaxosSessionMonTID uint64
	FSID               ceph.FSID
	OSD                OSDStat
	PGs                []PGStatEntry
	Epoch              uint32
	Stamp              ceph.UTime
	PoolStats          []PoolStatfs
}

// RawPGStat is one MPGStats pg_stat entry: a complete pg_stat_t structure.
type RawPGStat struct {
	PG   ceph.PGID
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
	FSID         ceph.FSID
	OSDStat      []byte
	PGs          []RawPGStat
	Epoch        uint32
	PoolStats    []RawPoolStatfs
}
