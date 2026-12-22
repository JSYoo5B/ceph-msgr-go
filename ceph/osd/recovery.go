package osd

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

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
// ObjectRecoveryInfo 3/1 including the requested version and subsets.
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
// order. Info is a complete ObjectRecoveryInfo 3/1. Supply entries in
// native order and keep all slices stable until Send returns.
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
