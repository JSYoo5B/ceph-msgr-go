package osd

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// ECSubWrite is the identity of an ECSubWrite: its structure version (4 or
// 5), the sending shard, the sub-operation TID the reply returns and
// the originating request. Rest is the remainder of the structure as
// written: object, statistics, transaction, versions, log entries, temporary
// objects, hit-set history, pg_committed_to and the backfill flag.
type ECSubWrite struct {
	Version uint8
	From    ceph.PGShard
	TID     uint64
	ReqID   OSDReqID
	Rest    []byte
}

// ECSubWriteReply is an ECSubWriteReply (structure 1/1), decoded whole.
type ECSubWriteReply struct {
	From               ceph.PGShard
	TID                uint64
	LastComplete       ceph.EVersion
	Committed, Applied bool
}

// ECSubRead is the identity of an ECSubRead: its structure version (3 or 4),
// the sending shard and the TID the reply returns. Rest is the
// remainder as written: extents to read, attributes to read and subchunks.
//
// An Umbrella OSD always writes version 4. It appends omap_read_from, a map of
// object to the key to read after and a byte limit, and omap_headers_to_read,
// the set of objects whose OMAP header is wanted. Both are empty unless the
// primary recovers an object of a pool that supports OMAP. A shard must answer
// them in an ECSubReadReply of version 3. An Umbrella OSD also reads version 3
// and then asks for no OMAP.
type ECSubRead struct {
	Version uint8
	From    ceph.PGShard
	TID     uint64
	Rest    []byte
}

// ECSubReadReply is the identity of an ECSubReadReply: its structure version
// (1 to 3), the replying shard and the TID of the read it answers.
// Rest is the remainder as written: buffer lengths and results (versions 2
// and 3) or buffers (version 1), attributes and errors.
//
// An Umbrella OSD writes version 3 to a peer with SERVER_TENTACLE. It appends
// three maps by object: omap_headers_read with the header bytes,
// omap_entries_read with the keys and values, and omaps_complete with a
// boolean. They are empty in the answer to an ECSubRead of version 3.
//
// A shard that answers the OMAP part of an ECSubRead of version 4 returns the
// header and the next entries, and sets omaps_complete to true once no entry
// is left or if the object has no OMAP. The primary repeats the read from the
// last key until then. Without the field, or in an older version, the recovery
// of an object with OMAP does not finish. With true but without the entries,
// the recovered object loses its OMAP
// (ceph/ceph/blob/v21.2.2/src/osd/ECBackend.cc and ECCommon.cc).
type ECSubReadReply struct {
	Version uint8
	From    ceph.PGShard
	TID     uint64
	Rest    []byte
}

// OSDECSubOpWrite is MOSDECSubOpWrite 2/1; version 1 is refused. Data is the
// message's data segment unchanged: the transaction's write data for an
// ECSubWrite of version 5.
type OSDECSubOpWrite struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubWrite
	Trace              BlkinTrace
	Data               []byte
}

// OSDECSubOpWriteReply is MOSDECSubOpWriteReply 2/1; version 1 is refused.
// A stock shard sends it at CEPH_MSG_PRIO_HIGH (ECBackend::sub_write_committed
// in ceph/ceph/blob/v20.2.4/src/osd/ECBackend.cc), which the encoder writes.
type OSDECSubOpWriteReply struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubWriteReply
	Trace              BlkinTrace
}

// OSDECSubOpRead is MOSDECSubOpRead 4/1; versions 1 to 3 are refused. Cost
// is the primary's mClock cost estimate (0 from a primary on the legacy
// scheduler).
type OSDECSubOpRead struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubRead
	Trace              BlkinTrace
	Cost               uint64
}

// OSDECSubOpReadReply is MOSDECSubOpReadReply 2/1; version 1 is refused.
// Data is the message's data segment unchanged: the read buffers for an
// ECSubReadReply of version 2 or 3.
type OSDECSubOpReadReply struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubReadReply
	Trace              BlkinTrace
	Data               []byte
}
