package mds

// Capability operations (CEPH_CAP_OP_*).
const (
	// CapOpGrant grants the client capabilities.
	CapOpGrant uint32 = iota
	// CapOpRevoke asks the client to return capabilities.
	CapOpRevoke
	// CapOpTrunc reports a file truncation to the client.
	CapOpTrunc
	// CapOpExport notifies the client of a capability transfer out.
	CapOpExport
	// CapOpImport notifies the client of a capability transfer in.
	CapOpImport
	// CapOpUpdate reports client capability state to the MDS.
	CapOpUpdate
	// CapOpDrop relinquishes unused client capabilities.
	CapOpDrop
	// CapOpFlush submits dirty client metadata to the MDS.
	CapOpFlush
	// CapOpFlushAck confirms the metadata flush to the client.
	CapOpFlushAck
	// CapOpFlushSnap submits client snapshot metadata to the MDS.
	CapOpFlushSnap
	// CapOpFlushSnapAck confirms a snapshot flush to the client.
	CapOpFlushSnapAck
	// CapOpRelease returns a capability to the MDS.
	CapOpRelease
	// CapOpRenew requests a capability renewal from the MDS.
	CapOpRenew
)

// Lease actions (CEPH_MDS_LEASE_*) and snapshot operations (CEPH_SNAP_OP_*).
const (
	// LeaseRevoke requests return of a dentry lease.
	LeaseRevoke uint8 = 1
	// LeaseRelease returns a dentry lease.
	LeaseRelease uint8 = 2
	// LeaseRenew requests a lease extension.
	LeaseRenew uint8 = 3

	// SnapOpUpdate updates snapshot realm metadata.
	SnapOpUpdate uint32 = 0
	// SnapOpCreate signals snapshot creation.
	SnapOpCreate uint32 = 1
	// SnapOpDestroy signals snapshot deletion.
	SnapOpDestroy uint32 = 2
	// SnapOpSplit announces a snapshot realm split.
	SnapOpSplit uint32 = 3
)

// CapPeer is ceph_mds_cap_peer (EXPORT target or IMPORT source).
type CapPeer struct {
	CapID          uint64
	IssueSeq, MSeq uint32
	MDS            int32
	Flags          uint8
}

// Caps is one MClientCaps message. The Messenger header carries the
// flush TID for FLUSH and FLUSH_ACK. The encoder derives the lengths of
// Xattrs (sent in the middle segment) and SnapTrace from their contents.
// For EXPORT only Peer is meaningful in the zero-padded wire body.
// Quincy clients and ranks send version 11 without fscrypt fields. FscryptAuth and
// FscryptFile are then nil, whatever the inode holds.
type Caps struct {
	// SubvolumeID is present in Umbrella, including when its value is zero.
	// A nil pointer selects the earlier layout on encode. A server sending
	// version 11 refuses a non-nil ID or nonempty fscrypt fields.
	SubvolumeID                 *uint64
	Op                          uint32
	Ino, Realm, CapID           uint64
	Seq, IssueSeq               uint32
	Caps, Wanted, Dirty         uint32
	MigrateSeq                  uint32
	SnapFollows                 uint64
	UID, GID, Mode, NLink       uint32
	XattrVersion                uint64
	Size, MaxSize, TruncateSize uint64
	TruncateSeq                 uint32
	MTime, ATime, CTime         Time
	Layout                      FileLayout
	TimeWarpSeq                 uint32
	Peer                        CapPeer
	SnapTrace                   []byte
	Xattrs                      []byte
	Flock                       []byte
	InlineVersion               uint64
	InlineData                  []byte
	OSDEpochBarrier             uint32
	OldestFlushTID              uint64
	CallerUID, CallerGID        uint32
	BTime                       Time
	ChangeAttr                  uint64
	Flags                       uint32
	Files, Subdirs              int64
	FscryptAuth, FscryptFile    []byte
}

// CapItem is ceph_mds_cap_item, one released capability.
type CapItem struct {
	Ino, CapID           uint64
	MigrateSeq, IssueSeq uint32
}

// Lease is MClientLease: ceph_mds_lease and a dentry name.
type Lease struct {
	Action      uint8
	Mask        uint16
	Ino         uint64
	First, Last uint64
	Seq         uint32
	DurationMS  uint32
	DentryName  string
}

// Snap is MClientSnap: an operation, optional split realm with the inodes and
// child realms moving into it, and a raw snap trace blob.
type Snap struct {
	Op                     uint32
	Split                  uint64
	SplitInos, SplitRealms []uint64
	Trace                  []byte
}

// Quota is MClientQuota: recursive statistics and the quota of one inode.
type Quota struct {
	Ino                      uint64
	RCTime                   Time
	RBytes, RFiles, RSubdirs int64
	MaxBytes, MaxFiles       int64
}
