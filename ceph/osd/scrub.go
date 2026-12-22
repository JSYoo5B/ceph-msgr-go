package osd

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// ScrubReserveOp identifies a MOSDScrubReserve operation.
type ScrubReserveOp int32

// Reservation operations in Tentacle, in wire order.
const (
	ScrubRequest ScrubReserveOp = iota
	ScrubGrant
	ScrubRelease
	ScrubReject
)

// OSDScrubReserve carries MOSDScrubReserve, exclusively header 3/1.
// WaitForResources permits queuing. Nonce may be zero even on a grant.
// The consumer decides whether to respond and supplies the sender shard.
type OSDScrubReserve struct {
	PG               SPGID
	MapEpoch         uint32
	Op               ScrubReserveOp
	From             ceph.PGShard
	Nonce            uint32
	WaitForResources bool
}

// OSDRepScrub carries MOSDRepScrub, exclusively header 9/6 with the
// all-ones seed. Start is inclusive and End exclusive. MinEpoch identifies
// the interval for a reply. The consumer supplies both versions and all
// scheduling fields, including a zero priority for the PG default.
type OSDRepScrub struct {
	PG                 SPGID
	ScrubFrom, ScrubTo ceph.EVersion
	MapEpoch           uint32
	Chunky             bool
	Start, End         HObject
	Deep               bool
	MinEpoch           uint32
	AllowPreemption    bool
	Priority           int32
	HighPriority       bool
}

// OSDRepScrubMap carries MOSDRepScrubMap, exclusively header 2/1.
// Map aliases the owned data segment on receipt. The sender supplies a
// complete encoded map even when preempted and keeps it stable during Send.
// Only the session message limit is enforced on these opaque bytes.
type OSDRepScrubMap struct {
	PG        SPGID
	MapEpoch  uint32
	From      ceph.PGShard
	Preempted bool
	Map       []byte
}
