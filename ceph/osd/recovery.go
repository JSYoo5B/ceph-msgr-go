package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

var (
	// ErrRecoveryPushCount refuses more than 65536 operations in one push.
	ErrRecoveryPushCount = errors.New("ceph: recovery push count exceeded")
	// ErrRecoveryOmapCount refuses over 1048576 omap entries across one push.
	ErrRecoveryOmapCount = errors.New("ceph: recovery omap entry count exceeded")
	// ErrRecoveryAttributes refuses more than 16 MiB of encoded attribute
	// entries across one push, including key and value length prefixes.
	ErrRecoveryAttributes = errors.New("ceph: recovery attribute bytes exceeded")
)

// RecoveryProgress preserves the consumer's position in a recovery stream.
// DataTo can cross holes. OmapTo is the first key still to include.
type RecoveryProgress struct {
	First, DataComplete bool
	DataTo              uint64
	OmapTo              string
	OmapComplete        bool
}

// RecoveryBatch identifies one direction of a PG transfer. Check both
// epochs and the cluster generation before applying an operation.
type RecoveryBatch struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	From               ceph.PGShard
	Cost               uint64
}

// RecoveryPull requests data at Progress. Info is a complete caller-owned
// ObjectRecoveryInfo including the requested version and subsets. RecoveryPush
// describes the versions that are received and sent.
type RecoveryPull struct {
	Object   HObject
	Info     []byte
	Progress RecoveryProgress
}

// RecoveryExtent locates consecutive payload bytes in the sparse object.
type RecoveryExtent struct{ Offset, Length uint64 }

// RecoveryEntry retains one ordered binary key and value pair.
type RecoveryEntry struct {
	Key   string
	Value []byte
}

// RecoveryPush carries a partial object. Data concatenates Included in
// order. Supply entries in native order and keep all slices stable until
// Send returns.
//
// Info is a complete ObjectRecoveryInfo. A received one keeps its original
// bytes and is 3/1 or, from an Umbrella OSD, 4/1. Version 4 only appends the
// 64-bit num_omap_keys, a statistic of erasure-coded recovery. Send takes 3/1
// alone, which an Umbrella OSD also reads, and refuses other versions with
// ErrOSDPeerContent. A consumer that answers with a received 4/1 has to
// rewrite it as 3/1 without the last field.
type RecoveryPush struct {
	Object           HObject
	Version          ceph.EVersion
	Data             []byte
	Included         []RecoveryExtent
	OmapHeader       []byte
	Omap, Attributes []RecoveryEntry
	Info             []byte
	Before, After    RecoveryProgress
}

// OSDPGPull carries an explicit batch of requests to a peer.
type OSDPGPull struct {
	RecoveryBatch
	Pulls []RecoveryPull
}

// OSDPGPush carries recovery data or the response to a pull.
type OSDPGPush struct {
	RecoveryBatch
	Pushes []RecoveryPush
	Repair bool
}

// OSDPGPushReply names only objects. Correlating each with an outstanding
// version and chunk requires the consumer's own per-peer transfer state.
type OSDPGPushReply struct {
	RecoveryBatch
	Objects []HObject
}

// OSDPGScan requests a digest (1) or returns it (2). Digest is the raw
// data segment owned by the received message or supplied by the caller.
type OSDPGScan struct {
	Op, MapEpoch, QueryEpoch uint32
	PG                       SPGID
	Begin, End               HObject
	From                     ceph.PGShard
	Digest                   []byte
}

// OSDPGBackfill reports progress (2), finish (3) or finish acknowledgement
// (4). LegacyStats and Stats are separate complete native structures.
// A finish acknowledgement makes no assertion about disk persistence.
type OSDPGBackfill struct {
	Op, MapEpoch, QueryEpoch uint32
	PG                       SPGID
	Last                     HObject
	LegacyStats, Stats       []byte
}

// OSDRecoveryReserve requests (0), grants (1), releases (2) or revokes
// (3) a recovery slot. The consumer decides every response.
type OSDRecoveryReserve struct {
	PG                       SPGID
	QueryEpoch, Op, Priority uint32
}

// OSDBackfillReserve requests (0), grants (1), rejects for fullness (2),
// releases (3), revokes for fullness (4) or revokes (5) a backfill slot.
// Legacy reports a received 3/3 envelope, which carries no byte counts
// and conflates operations 2 through 5. Send selects the peer's format.
type OSDBackfillReserve struct {
	PG                       SPGID
	QueryEpoch, Op, Priority uint32
	PrimaryBytes, ShardBytes int64
	Legacy                   bool
}

// RecoveryObject identifies a versioned object in a deletion batch.
type RecoveryObject struct {
	Object  HObject
	Version ceph.EVersion
}

// OSDPGRecoveryDelete requests explicit deletions on the receiving shard.
// The sender owns Objects until Send returns.
type OSDPGRecoveryDelete struct {
	RecoveryBatch
	Objects []RecoveryObject
}

// OSDPGRecoveryDeleteReply reports the objects acknowledged by the consumer.
// The sender owns Objects until Send returns.
type OSDPGRecoveryDeleteReply struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	From               ceph.PGShard
	Objects            []RecoveryObject
}

// OSDPGBackfillRemove identifies surplus objects in a scan interval.
// The sender owns Objects until Send returns.
type OSDPGBackfillRemove struct {
	PG       SPGID
	MapEpoch uint32
	Objects  []RecoveryObject
}
