package osd

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// ECSubWrite is the identity of an ECSubWrite: its structure version (4 or
// 5, above), the sending shard, the sub-operation TID the reply returns and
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

// ECSubRead is the identity of an ECSubRead: its structure version (3,
// above), the sending shard and the TID the reply returns. Rest is the
// remainder as written: extents to read, attributes to read and subchunks.
type ECSubRead struct {
	Version uint8
	From    ceph.PGShard
	TID     uint64
	Rest    []byte
}

// ECSubReadReply is the identity of an ECSubReadReply: its structure version
// (2 or 1, above), the replying shard and the TID of the read it answers.
// Rest is the remainder as written: buffer lengths and results (version 2)
// or buffers (version 1), attributes and errors.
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
// ECSubReadReply of version 2.
type OSDECSubOpReadReply struct {
	PG                 SPGID
	MapEpoch, MinEpoch uint32
	Op                 ECSubReadReply
	Trace              BlkinTrace
	Data               []byte
}
