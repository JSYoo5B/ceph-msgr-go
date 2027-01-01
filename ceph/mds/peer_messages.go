package mds

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

var (
	// ErrPeerMessageContent refuses inter-rank message content the
	// pinned encoder could not have written, or that would make the encoded
	// message exceed the frame limit. An encoder returning it built nothing;
	// a decoder returning it received such content.
	ErrPeerMessageContent = errors.New("ceph mds: invalid MDS peer message content")
	// ErrPeerMessageVersion refuses an inter-rank message whose
	// header version or compat is not the one the pinned class writes. It
	// wraps wire.ErrVersion.
	ErrPeerMessageVersion = fmt.Errorf("ceph mds: MDS peer message header version not admitted: %w", wire.ErrVersion)
)

// DirFrag is a dirfrag_t: a directory inode number and an encoded frag_t
// (bit count in the top byte, value in the low 24 bits, include/ceph_frag.h).
// std::map and std::set order it by inode number, then as frag_t::operator<
// does (include/frag.h): by the frag's value, then by its bit count, which is
// not the order of the encoded word.
type DirFrag struct {
	// Ino is the directory's inode number.
	Ino uint64
	// Frag is the frag_t as encoded (_enc).
	Frag uint32
}

// EntityName is an entity_name_t: an entity type (CEPH_ENTITY_TYPE_*) and a
// number. std::map orders it by type, then by the signed number.
type EntityName struct {
	// Type is the entity type, for example 0x02 for an MDS or 0x08 for a
	// client.
	Type uint8
	// Num is the entity number: a rank, client or global ID.
	Num int64
}

// MetaReqID is a metareqid_t, the identity of a metadata request: the
// requesting entity and its transaction ID. std::map orders it by name, then
// by TID.
type MetaReqID struct {
	// Name is the entity that issued the request.
	Name EntityName
	// TID is the request's transaction ID at that entity.
	TID uint64
}

// Authority is an mds_authority_t (std::pair<mds_rank_t, mds_rank_t>): the
// authoritative rank and, during a migration, the second rank. -1 is
// CDIR_AUTH_PARENT's rank and -2 CDIR_AUTH_UNKNOWN's.
type Authority struct {
	// First is the authoritative rank.
	First int32
	// Second is the other rank of an ambiguous authority, or -2 (unknown).
	Second int32
}

// Backpointer is an inode_backpointer_t 2/2: one ancestor link of an inode.
type Backpointer struct {
	// DirIno is the containing directory's inode number.
	DirIno uint64
	// Name is the linking dentry name.
	Name string
	// Version is the child's version when the backpointer was created.
	Version uint64
}

// PeerMessage holds exactly one inter-rank message. Decoded slices belong to the receiver.
type PeerMessage struct {
	PeerRequest    *PeerRequest
	Lock           *Lock
	InodeFileCaps  *InodeFileCaps
	TableRequest   *TableRequest
	Heartbeat      *Heartbeat
	RankPing       *RankPing
	RankMetrics    *RankMetrics
	Scrub          *Scrub
	ScrubStats     *ScrubStats
	QuiesceListing *QuiesceListing
	QuiesceAck     *QuiesceAck
	RankRequest    *RankRequest
	RankReply      *RankReply

	// Cache port.
	Resolve           *Resolve
	ResolveAck        *ResolveAck
	CacheRejoin       *CacheRejoin
	Discover          *Discover
	DiscoverReply     *DiscoverReply
	DirUpdate         *DirUpdate
	CacheExpire       *CacheExpire
	DentryUnlink      *DentryUnlink
	DentryLink        *DentryLink
	FragmentNotify    *FragmentNotify
	FragmentNotifyAck *FragmentNotifyAck
	FindIno           *FindIno
	FindInoReply      *FindInoReply
	OpenIno           *OpenIno
	OpenInoReply      *OpenInoReply
	SnapUpdate        *SnapUpdate
	// Migrator port.
	ExportDirDiscover    *ExportDirDiscover
	ExportDirDiscoverAck *ExportDirDiscoverAck
	ExportDirCancel      *ExportDirCancel
	ExportDirPrep        *ExportDirPrep
	ExportDirPrepAck     *ExportDirPrepAck
	ExportDir            *ExportDir
	ExportDirAck         *ExportDirAck
	ExportDirNotify      *ExportDirNotify
	ExportDirNotifyAck   *ExportDirNotifyAck
	ExportDirFinish      *ExportDirFinish
	ExportCaps           *ExportCaps
	ExportCapsAck        *ExportCapsAck
	GatherCaps           *GatherCaps
}
