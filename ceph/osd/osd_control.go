package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ErrOSDControlContent reports consumer-supplied OSD control content that
// cannot be encoded as the pinned encoder would: a malformed raw structure,
// keys out of map order or a frame over the limit.
var ErrOSDControlContent = errors.New("ceph messenger: invalid OSD control message content")

// SPGID is an spg_t (structure 1/1): a pg_t and an erasure-code shard, -1
// (NO_SHARD) for a replicated PG.
type SPGID struct {
	PG    ceph.PGID
	Shard int8
}

// PGTempEntry is one MOSDPGTemp pg_temp entry: the requested acting set.
type PGTempEntry struct {
	PG   ceph.PGID
	OSDs []int32
}

// OSDBoot is MOSDBoot 7/7 (messages/MOSDBoot.h). Superblock is a complete
// OSDSuperblock structure. OSDFeatures is the consumer's feature claim,
// carried unchanged.
type OSDBoot struct {
	PaxosVersion                            uint64
	Superblock                              []byte
	HBBackAddrs, ClusterAddrs, HBFrontAddrs []ceph.Address
	BootEpoch                               uint32
	Metadata                                map[string]string
	OSDFeatures                             uint64
}

// OSDAlive is MOSDAlive 1/1: the up_thru wanted.
type OSDAlive struct {
	PaxosVersion uint64
	Want         uint32
}

// OSDFailure flags are defined in Ceph v20.2.4 src/messages/MOSDFailure.h.
const (
	// OSDFailureAlive withdraws a failure report.
	OSDFailureAlive uint8 = 0
	// OSDFailureFailed reports a peer failure.
	OSDFailureFailed uint8 = 1
	// OSDFailureImmediate requests immediate handling when combined with
	// OSDFailureFailed. Used alone it withdraws the report.
	OSDFailureImmediate uint8 = 2
)

// OSDFailure is MOSDFailure 4/4. FailedFor counts seconds. Without
// OSDFailureFailed in Flags, including when Flags is zero, the MON cancels
// this reporter's failure report for TargetOSD (Ceph v20.2.4
// src/mon/OSDMonitor.cc).
type OSDFailure struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	TargetOSD    int32
	TargetAddrs  []ceph.Address
	Epoch        uint32
	Flags        uint8
	FailedFor    int32
}

// OSDMarkMeDown is MOSDMarkMeDown 4/3, sent by an OSD and echoed by the MON
// when RequestAck is set.
type OSDMarkMeDown struct {
	PaxosVersion            uint64
	FSID                    ceph.FSID
	TargetOSD               int32
	TargetAddrs             []ceph.Address
	Epoch                   uint32
	RequestAck, DownAndDead bool
}

// OSDMarkMeDead is MOSDMarkMeDead 1/1.
type OSDMarkMeDead struct {
	PaxosVersion uint64
	FSID         ceph.FSID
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
	PGs                  []ceph.PGID
	MinLastEpochClean    uint32
	LastPurgedSnapsScrub ceph.UTime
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
	PG           ceph.PGID
}

// OSDPGReadyToMerge is MOSDPGReadyToMerge 1/1.
type OSDPGReadyToMerge struct {
	PaxosVersion                     uint64
	PG                               ceph.PGID
	SourceVersion, TargetVersion     ceph.EVersion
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
	Snaps []ceph.SnapInterval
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
	Stamp ceph.UTime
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
	FSID         ceph.FSID
	Epoch        uint32
	PGs          []SPGID
	Repair, Deep bool
}

// OSDForceRecovery is a received MOSDForceRecovery 2/2. The 1/1 form, which
// carries pg_t values, is written only to a session without SERVER_MIMIC,
// which the OSD role always negotiates; it is refused.
type OSDForceRecovery struct {
	FSID    ceph.FSID
	PGs     []SPGID
	Options uint8
}
