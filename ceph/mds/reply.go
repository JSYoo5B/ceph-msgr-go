package mds

// ReplyCap is ceph_mds_reply_cap.
type ReplyCap struct {
	Caps, Wanted uint32
	CapID        uint64
	Seq, MSeq    uint32
	Realm        uint64
	Flags        uint8
}

// FileLayout is the legacy ceph_file_layout plus the pool namespace that the
// versioned InodeStat carries separately.
type FileLayout struct {
	StripeUnit, StripeCount, ObjectSize, CASHash, ObjectStripeUnit, Unused uint32
	Pool                                                                   int32
	PoolNamespace                                                          string
}

// FragSplit is one fragtree_t split: fragment Frag is split by Bits.
type FragSplit struct {
	Frag uint32
	Bits int32
}

// InodeStat is the REPLY_ENCODING InodeStat (struct v6 through v9, compat 1). Xattrs keeps
// the raw xattr blob (an encoded map, or a zero count); OptionalMetadata keeps
// the raw optmetadata multiton envelope payload, the option vector that
// client/mds.DecodeOptionalMetadata reads.
//
// Quincy sends version 6, which ends with Fscrypt. FscryptAuth, FscryptFile and
// OptionalMetadata are then nil even if Fscrypt is true.
type InodeStat struct {
	// SubvolumeID is present in Umbrella, including when its value is zero.
	// Nil means the received InodeStat predates version 9.
	SubvolumeID                              *uint64
	Ino, SnapID                              uint64
	Rdev                                     uint32
	Version, XattrVersion                    uint64
	Cap                                      ReplyCap
	Layout                                   FileLayout
	CTime, MTime, ATime                      Time
	TimeWarpSeq                              uint32
	Size, MaxSize, TruncateSize              uint64
	TruncateSeq                              uint32
	Mode, UID, GID, NLink                    uint32
	Files, Subdirs, RBytes, RFiles, RSubdirs int64
	RCTime                                   Time
	FragTree                                 []FragSplit
	Symlink                                  string
	DirHash                                  uint8
	DirLayout                                [8]byte
	Xattrs                                   []byte
	InlineVersion                            uint64
	InlineData                               []byte
	QuotaMaxBytes, QuotaMaxFiles             int64
	BTime                                    Time
	ChangeAttr                               uint64
	DirPin                                   int32
	SnapBTime                                Time
	RSnaps                                   int64
	SnapMetadata                             map[string]string
	Fscrypt                                  bool
	FscryptAuth, FscryptFile                 []byte
	OptionalMetadata                         []byte
}

// DirStat is the versioned DirStat (v1/compat1).
type DirStat struct {
	Frag         uint32
	Auth         int32
	Distribution []int32
}

// LeaseStat is the versioned LeaseStat (v2/compat1).
type LeaseStat struct {
	Mask          uint16
	DurationMS    uint32
	Seq           uint32
	AlternateName []byte
}

// Trace is the decoded reply trace: the dentry's parent directory inode, its
// dirstat, the dentry name and lease (when IsDentry), then the target inode
// (when IsTarget).
type Trace struct {
	DirInode   *InodeStat
	Dir        *DirStat
	DentryName string
	Lease      *LeaseStat
	Target     *InodeStat
}

// ReaddirEntry is one entry of a readdir reply's extra blob.
type ReaddirEntry struct {
	Name  string
	Lease LeaseStat
	Inode InodeStat
}

// Readdir is the decoded readdir extra blob.
type Readdir struct {
	Dir     DirStat
	Flags   uint16
	Entries []ReaddirEntry
}

// SnapRealm is SnapRealmInfoNew (v1 or v2, compat 1): ceph_mds_snap_realm with its
// own and prior-parent snapshot lists, plus last_modified and change_attr.
type SnapRealm struct {
	Ino, Created, Parent, ParentSince, Seq uint64
	Snaps, PriorParentSnaps                []uint64
	LastModified                           Time
	ChangeAttr                             uint64
	Flags                                  *uint32 // Present in Umbrella v2, including an explicit zero.
}
