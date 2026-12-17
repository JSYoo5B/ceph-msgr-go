package mds

// MMDSCacheRejoin ops (MMDSCacheRejoin::OP_*); MDCache::handle_cache_rejoin
// aborts on any other.
const (
	// CacheRejoinWeak advertises weak cache references during rejoin.
	CacheRejoinWeak int32 = 1
	// CacheRejoinStrong advertises strong cache references during rejoin.
	CacheRejoinStrong int32 = 2
	// CacheRejoinAck acknowledges cache rejoin.
	CacheRejoinAck int32 = 3
)

// SubtreeBounds is one entry of an MMDSResolve subtree map
// (std::map<dirfrag_t, std::vector<dirfrag_t>>).
type SubtreeBounds struct {
	// Root is the subtree root; entries are strictly ascending by it.
	Root DirFrag
	// Bounds are the subtree's bound dirfrags in the order given.
	Bounds []DirFrag
}

// Resolve is one MMDSResolve 1/1, which a rank sends every peer when it
// enters resolve.
type Resolve struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Subtrees are the sender's subtrees and their bounds.
	Subtrees []SubtreeBounds
	// AmbiguousImports are the imports the sender has not yet resolved.
	AmbiguousImports []SubtreeBounds
	// PeerRequests is the raw std::map<metareqid_t,
	// MMDSResolve::peer_request>: each entry a request ID and a peer_request
	// 1/1 (an inode-caps bufferlist and a committing bool).
	PeerRequests []byte
	// TableClients is the raw std::list<MMDSResolve::table_client>: each a
	// table type (u8) and a std::set<version_t> of pending commits.
	TableClients []byte
}

// ResolveCommit is one entry of an MMDSResolveAck commit map
// (std::map<metareqid_t, bufferlist>).
type ResolveCommit struct {
	// ReqID is the peer request to commit; entries are strictly ascending
	// by it.
	ReqID MetaReqID
	// Data is the raw bufferlist content (the rollback the peer sends back,
	// empty in MDCache::add_commit).
	Data []byte
}

// ResolveAck is one MMDSResolveAck 1/1.
type ResolveAck struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Commit are the peer requests to commit.
	Commit []ResolveCommit
	// Abort are the peer requests to abort, in the order given (a
	// std::vector).
	Abort []MetaReqID
}

// CacheRejoin is one MMDSCacheRejoin 2/1. Op is decoded; every set is raw,
// in the field order of encode_payload. InodeBase, InodeLocks and
// ImportedCaps are bufferlist contents; every other field is a raw
// collection. ClientMap is encoded with the session's
// features (the stock sender's MDS-peer session; MDCache fills it from
// clients whose sessions use the up features).
type CacheRejoin struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Op is CacheRejoinWeak, CacheRejoinStrong or CacheRejoinAck.
	Op int32
	// StrongInodes: std::map<vinodeno_t, inode_strong> (nonce, caps
	// wanted, file, nest and dft lock states).
	StrongInodes []byte
	// InodeBase: bufferlist of (ino, last, encoded inode base) records.
	InodeBase []byte
	// InodeLocks: bufferlist of (ino, last, nonce, lock state) records.
	InodeLocks []byte
	// InodeScatterlocks: std::map<inodeno_t, lock_bls> (file, nest and dft
	// lock state bufferlists).
	InodeScatterlocks []byte
	// AuthpinnedInodes: std::map<vinodeno_t, std::list<peer_reqid>>.
	AuthpinnedInodes []byte
	// FrozenAuthpinInodes: std::map<vinodeno_t, peer_reqid>.
	FrozenAuthpinInodes []byte
	// XlockedInodes: std::map<vinodeno_t, std::map<__s32, peer_reqid>>.
	XlockedInodes []byte
	// WrlockedInodes: std::map<vinodeno_t, std::map<__s32,
	// std::list<peer_reqid>>>.
	WrlockedInodes []byte
	// CapExports: std::map<inodeno_t, std::map<client_t, cap_reconnect_t>>.
	CapExports []byte
	// ClientMap: std::map<client_t, entity_inst_t>.
	ClientMap []byte
	// ImportedCaps: bufferlist of the imported capability map.
	ImportedCaps []byte
	// StrongDirfrags: std::map<dirfrag_t, dirfrag_strong> (nonce, dir_rep).
	StrongDirfrags []byte
	// DirfragBases: std::map<dirfrag_t, bufferlist>.
	DirfragBases []byte
	// Weak: std::map<inodeno_t, std::map<string_snap_t, dn_weak>>.
	Weak []byte
	// WeakDirfrags: std::set<dirfrag_t>.
	WeakDirfrags []byte
	// WeakInodes: std::set<vinodeno_t>.
	WeakInodes []byte
	// StrongDentries: std::map<dirfrag_t, std::map<string_snap_t,
	// dn_strong>>.
	StrongDentries []byte
	// AuthpinnedDentries: std::map<dirfrag_t, std::map<string_snap_t,
	// std::list<peer_reqid>>>.
	AuthpinnedDentries []byte
	// XlockedDentries: std::map<dirfrag_t, std::map<string_snap_t,
	// peer_reqid>>.
	XlockedDentries []byte
	// ClientMetadataMap: std::map<client_t, client_metadata_t>.
	ClientMetadataMap []byte
}

// Discover is one MDiscover 1/1: a request for the replicas along a path.
type Discover struct {
	// TID is the header transaction ID (MDCache's discover tid), which the
	// reply repeats.
	TID uint64
	// BaseIno is the inode the path starts from (1 is the root).
	BaseIno uint64
	// BaseFrag is the base directory's frag_t as encoded.
	BaseFrag uint32
	// SnapID is the snapshot the path is resolved in.
	SnapID uint64
	// Want is the wanted path relative to the base.
	Want FilePath
	// WantBaseDir asks for the base directory too.
	WantBaseDir bool
	// PathLocked tells the auth the path is locked by the requester.
	PathLocked bool
}

// DiscoverReply is one MDiscoverReply 2/2.
type DiscoverReply struct {
	// TID is the header transaction ID: the MDiscover's, or 0 for an
	// unsolicited reply.
	TID uint64
	// BaseIno is the inode the trace starts from.
	BaseIno uint64
	// BaseFrag is the base directory's frag_t as encoded.
	BaseFrag uint32
	// WantedBaseDir and PathLocked repeat the request's flags.
	WantedBaseDir, PathLocked bool
	// WantedSnapID is the request's snapshot.
	WantedSnapID uint64
	// ErrorDentry flags a missing dentry, named by ErrorDentryName.
	ErrorDentry bool
	// ErrorDir flags a missing directory.
	ErrorDir bool
	// ErrorDentryName is the dentry that was not found.
	ErrorDentryName string
	// DirAuthHint is the rank believed authoritative for the next
	// directory, or -2 (CDIR_AUTH_UNKNOWN).
	DirAuthHint int32
	// Unsolicited marks a reply not answering an MDiscover.
	Unsolicited bool
	// StartsWith is what Trace starts with: 0 a dirfrag, 1 a dentry, 2 an
	// inode (MDiscoverReply::DIR, DENTRY, INODE).
	StartsWith uint8
	// Trace is the raw bufferlist of replica encodings.
	Trace []byte
}

// DirUpdate is one MDirUpdate 1/1: a directory's replication state.
type DirUpdate struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// FromMDS is the sending rank.
	FromMDS int32
	// DirFrag is the updated directory fragment.
	DirFrag DirFrag
	// DirRep is the replication mode (CDir::REP_NONE 0, REP_ALL 1, REP_LIST
	// 2).
	DirRep int32
	// Discover is 5 when the receiver should discover the path, else 0.
	Discover int32
	// DirRepBy are the ranks replicating it, strictly ascending (a
	// std::set).
	DirRepBy []int32
	// Path is the directory's path.
	Path FilePath
}

// ExpireInode is one inode expiry: a vinodeno_t and the replica nonce.
type ExpireInode struct {
	// Ino and Snap are the vinodeno_t; entries are strictly ascending by
	// them.
	Ino, Snap uint64
	// Nonce is the expired replica's nonce.
	Nonce uint32
}

// ExpireDir is one dirfrag expiry.
type ExpireDir struct {
	// DirFrag is the expired dirfrag; entries are strictly ascending by it.
	DirFrag DirFrag
	// Nonce is the expired replica's nonce.
	Nonce uint32
}

// ExpireDentry is one dentry expiry.
type ExpireDentry struct {
	// Name and Last are the dentry name and last snapshot
	// (std::pair<std::string, snapid_t>); entries are strictly ascending by
	// them.
	Name string
	Last uint64
	// Nonce is the expired replica's nonce.
	Nonce uint32
}

// ExpireDentries are the dentry expiries of one dirfrag.
type ExpireDentries struct {
	// DirFrag is the dentries' directory fragment; entries are strictly
	// ascending by it.
	DirFrag DirFrag
	// Dentries are the expiries.
	Dentries []ExpireDentry
}

// ExpireRealm is one MCacheExpire::realm, the expiries under one subtree
// root.
type ExpireRealm struct {
	// Root is the realm's subtree root; realms are strictly ascending by it.
	Root DirFrag
	// Inodes, Dirs and Dentries are the realm's expiries.
	Inodes   []ExpireInode
	Dirs     []ExpireDir
	Dentries []ExpireDentries
}

// CacheExpire is one MCacheExpire, header 1/1 on the wire (the class
// defaults to 1/0).
type CacheExpire struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// From is the sending rank.
	From int32
	// Realms are the expiries by realm.
	Realms []ExpireRealm
}

// DentryUnlink is one MDentryUnlink 1/1.
type DentryUnlink struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// DirFrag and Name identify the unlinked dentry.
	DirFrag DirFrag
	Name    string
	// Stray is the raw bufferlist of the stray dentry and inode replicas
	// (straybl; snapbl is not encoded).
	Stray []byte
}

// DentryLink is one MDentryLink 1/1.
type DentryLink struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Subtree is the subtree root the dentry lies under.
	Subtree DirFrag
	// DirFrag and Name identify the linked dentry.
	DirFrag DirFrag
	Name    string
	// IsPrimary marks a primary link (Replica holds an inode replica)
	// rather than a remote one.
	IsPrimary bool
	// Replica is the raw bufferlist of the dentry link replica.
	Replica []byte
}

// FragmentNotify is one MMDSFragmentNotify 2/1.
type FragmentNotify struct {
	// TID is the header transaction ID (the fragmenting operation's), which
	// the ack repeats.
	TID uint64
	// BaseDirFrag is the fragment being split or merged.
	BaseDirFrag DirFrag
	// Bits is the split (positive) or merge (negative) bit count.
	Bits int8
	// Base is the raw bufferlist of the resulting dirfrag replicas.
	Base []byte
	// AckWanted asks for an MMDSFragmentNotifyAck.
	AckWanted bool
}

// FragmentNotifyAck is one MMDSFragmentNotifyAck, header 1/1 on the wire
// (the class defaults to 1/0).
type FragmentNotifyAck struct {
	// TID is the header transaction ID, the MMDSFragmentNotify's.
	TID uint64
	// BaseDirFrag and Bits repeat the notify's.
	BaseDirFrag DirFrag
	Bits        int8
}

// FindIno is one MMDSFindIno 1/1. Its request ID is a payload field; the
// header TID stays 0 at stock senders.
type FindIno struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// RequestTID is the payload tid the reply repeats.
	RequestTID uint64
	// Ino is the inode searched for.
	Ino uint64
}

// FindInoReply is one MMDSFindInoReply 1/1.
type FindInoReply struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// RequestTID is the MMDSFindIno's payload tid.
	RequestTID uint64
	// Path is the inode's path, empty when not found.
	Path FilePath
}

// OpenIno is one MMDSOpenIno 1/1.
type OpenIno struct {
	// TID is the header transaction ID (the open request's), which the
	// reply repeats.
	TID uint64
	// Ino is the inode to open.
	Ino uint64
	// Ancestors are the inode's known backtrace, nearest first.
	Ancestors []Backpointer
}

// OpenInoReply is one MMDSOpenInoReply 1/1.
type OpenInoReply struct {
	// TID is the header transaction ID, the MMDSOpenIno's.
	TID uint64
	// Ino is the inode asked for.
	Ino uint64
	// Ancestors are the backtrace the replier found.
	Ancestors []Backpointer
	// Hint is the rank to ask next, or -1 (MDS_RANK_NONE).
	Hint int32
	// Error is 0 or a negative errno.
	Error int32
}

// SnapUpdate is one MMDSSnapUpdate, header 1/1 on the wire (the class
// defaults to 1/0).
type SnapUpdate struct {
	// TID is the header transaction ID: the snap table transaction, or 0.
	TID uint64
	// Ino is the snap realm's inode.
	Ino uint64
	// SnapOp is the CEPH_SNAP_OP_* operation.
	SnapOp int16
	// SnapBlob is the raw bufferlist of the encoded snap realm.
	SnapBlob []byte
}
