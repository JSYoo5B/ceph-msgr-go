package mds

// RankObject identifies a cache object by inode or directory fragment and name.
type RankObject struct {
	Ino     uint64
	DirFrag DirFrag
	Name    string
	Snap    uint64
}

// PeerRequest carries a cross-rank metadata operation. TID is the header
// transaction, independent of ReqID. Inode and snapshot contents belong to
// the consumer. Witnesses must be strictly increasing.
type PeerRequest struct {
	TID                                uint64
	ReqID                              MetaReqID
	Attempt                            uint32
	Op                                 int16
	Flags, LockType                    uint16
	Object                             RankObject
	AuthPins                           []RankObject
	Source, Destination                FilePath
	Witnesses                          []int32
	Stamp                              Time
	Inode                              []byte
	InodeVersion                       uint64
	SourceRank                         int32
	Stray, SourceSnap, DestinationSnap []byte
	AlternateName                      string
}

// Lock carries the request identity and the consumer's lock data.
type Lock struct {
	TID           uint64
	Asker, Action int32
	ReqID         MetaReqID
	LockType      uint16
	Object        RankObject
	Data          []byte
}

// InodeFileCaps reports the rank's capability mask for an inode.
type InodeFileCaps struct {
	TID, Ino uint64
	Caps     uint32
}

// TableRequest carries a signed operation and an opaque table payload.
// ReqID identifies the request and TID identifies the table transaction.
type TableRequest struct {
	TID   uint64
	Table uint16
	Op    int16
	ReqID uint64
	Body  []byte
}

// RankLoad holds the two five-counter vectors and four load measurements
// of an MDS heartbeat, in wire order.
type RankLoad struct {
	Auth, All                                   [5]float64
	RequestRate, CacheHitRate, QueueLength, CPU float64
}

// RankImport is one rank's contribution to the heartbeat import map.
type RankImport struct {
	Rank int32
	Load float32
}

// Heartbeat carries one balancer round. Imports must be ordered by rank.
type Heartbeat struct {
	TID     uint64
	Load    RankLoad
	Beat    int32
	Imports []RankImport
}

// RankPing carries the sequence a consumer can echo in RankMetrics.
type RankPing struct{ TID, Sequence uint64 }

// RankMetrics carries the sender rank and ping sequence. Clients holds
// the encoded entity_inst_t to Metrics map, including its count, or nil
// for an empty map. Individual measurements stay opaque to the library.
// Appended subvolume and rank metrics are skipped on receive and omitted on send.
type RankMetrics struct {
	TID, Sequence uint64
	Rank          int32
	Clients       []byte
}

// Scrub carries an inter-rank scrub operation. Fragments holds the encoded
// fragset including its count, or nil for an empty set. Flags is preserved.
// Bit 4 marks a dirty remote dirfrag and requires an Umbrella peer. Setting
// it selects header 2/2. Other operations use 1/1 on send.
type Scrub struct {
	TID       uint64
	Op        int32
	Ino       uint64
	Fragments []byte
	Tag       string
	Origin    uint64
	Flags     uint32
}

// ScrubStats carries a scrub epoch and flags. Tags, Failures, Paths and
// Counters hold the counted native collections, or nil for empty collections.
type ScrubStats struct {
	TID                       uint64
	Epoch                     uint32
	Tags                      []byte
	Update, Aborting          bool
	Failures, Paths, Counters []byte
}

// QuiesceListing carries one peer's database version and age in native
// clock units. Sets holds the encoded set map including its count, or nil.
type QuiesceListing struct {
	TID, Origin  uint64
	Epoch        uint32
	Version, Age uint64
	Sets         []byte
}

// QuiesceAck carries a database version and the encoded root map with its
// count, or nil for an empty map. Origin is the peer GID.
type QuiesceAck struct {
	TID, Origin uint64
	Epoch       uint32
	Version     uint64
	Roots       []byte
}

// RankRequest is a client-format request sent by an MDS peer as itself.
// The pinned rank sends head version 1. Retry and Forward must fit in
// eight bits and owner IDs must equal the corresponding caller IDs.
type RankRequest struct {
	TID     uint64
	Request ClientRequest
}

// RankReply is the client-format reply to an MDS peer's request.
type RankReply struct {
	TID   uint64
	Reply ClientReply
}
