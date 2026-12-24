package mds

// RequestArgsBytes is sizeof(union ceph_mds_request_args) (packed; the
// setattr member is the largest).
const RequestArgsBytes = 56

// RequestFlagWantDentry is CEPH_MDS_FLAG_WANT_DENTRY of a request's flags.
const RequestFlagWantDentry = 2

// Metadata operation codes (CEPH_MDS_OP_*).
const (
	// OpLookup is the metadata request code for lookup.
	OpLookup uint32 = 0x00100
	// OpGetattr is the metadata request code for getattr.
	OpGetattr uint32 = 0x00101
	// OpLookupHash is the metadata request code for lookup hash.
	OpLookupHash uint32 = 0x00102
	// OpLookupParent is the metadata request code for lookup parent.
	OpLookupParent uint32 = 0x00103
	// OpLookupIno is the metadata request code for lookup ino.
	OpLookupIno uint32 = 0x00104
	// OpLookupName is the metadata request code for lookup name.
	OpLookupName uint32 = 0x00105
	// OpSetxattr is the metadata request code for setxattr.
	OpSetxattr uint32 = 0x01105
	// OpRmxattr is the metadata request code for rmxattr.
	OpRmxattr uint32 = 0x01106
	// OpSetlayout is the metadata request code for setlayout.
	OpSetlayout uint32 = 0x01107
	// OpSetattr is the metadata request code for setattr.
	OpSetattr uint32 = 0x01108
	// OpSetFileLock is the metadata request code for set file lock.
	OpSetFileLock uint32 = 0x01109
	// OpGetFileLock is the metadata request code for get file lock.
	OpGetFileLock uint32 = 0x00110
	// OpSetDirLayout is the metadata request code for set dir layout.
	OpSetDirLayout uint32 = 0x0110a
	// OpMknod is the metadata request code for mknod.
	OpMknod uint32 = 0x01201
	// OpLink is the metadata request code for link.
	OpLink uint32 = 0x01202
	// OpUnlink is the metadata request code for unlink.
	OpUnlink uint32 = 0x01203
	// OpRename is the metadata request code for rename.
	OpRename uint32 = 0x01204
	// OpMkdir is the metadata request code for mkdir.
	OpMkdir uint32 = 0x01220
	// OpRmdir is the metadata request code for rmdir.
	OpRmdir uint32 = 0x01221
	// OpSymlink is the metadata request code for symlink.
	OpSymlink uint32 = 0x01222
	// OpCreate is the metadata request code for create.
	OpCreate uint32 = 0x01301
	// OpOpen is the metadata request code for open.
	OpOpen uint32 = 0x00302
	// OpReaddir is the metadata request code for readdir.
	OpReaddir uint32 = 0x00305
	// OpLookupSnap is the metadata request code for lookup snap.
	OpLookupSnap uint32 = 0x00400
	// OpMksnap is the metadata request code for mksnap.
	OpMksnap uint32 = 0x01400
	// OpRmsnap is the metadata request code for rmsnap.
	OpRmsnap uint32 = 0x01401
	// OpLssnap is the metadata request code for lssnap.
	OpLssnap uint32 = 0x00402
	// OpRenamesnap is the metadata request code for renamesnap.
	OpRenamesnap uint32 = 0x01403
)

// FilePath is the filepath encoding: a base inode (0 for a purely relative
// path) and a relative path string.
type FilePath struct {
	Ino  uint64
	Path string
}

// RequestRelease is one ceph_mds_request_release record followed by its
// dentry name. The caller owns the capability/lease state it describes.
type RequestRelease struct {
	Ino, CapID                                   uint64
	Caps, Wanted, Seq, IssueSeq, MSeq, DentrySeq uint32
	DentryName                                   string
}

// ClientRequest is one MClientRequest (header v6/compat1, request head v3).
// Args is the raw packed ceph_mds_request_args union; op-specific builders
// fill it. Retry and Forward are the 32-bit attempt counts; their low bytes
// are also written to the legacy u8 fields as the native encoder does.
//
// Set OwnerUID and OwnerGID explicitly when creating an inode. The MDS
// uses these fields independently of CallerUID and CallerGID, except that
// a setgid parent supplies the group. Leaving OwnerUID zero selects root.
// Do not use 2^32-1 for either owner ID. The MDS asserts when it uses that
// value (Ceph v20.2.4 src/mds/Server.cc).
type ClientRequest struct {
	OldestClientTID      uint64
	MDSMapEpoch          uint32
	Flags                uint32
	Retry, Forward       uint32
	Op                   uint32
	CallerUID, CallerGID uint32
	Ino                  uint64
	Args                 [RequestArgsBytes]byte
	OwnerUID, OwnerGID   uint32
	Path, Path2          FilePath
	Releases             []RequestRelease
	Stamp                Time
	GIDs                 []uint64
	AlternateName        []byte
	FscryptAuth          []byte
	FscryptFile          []byte
	// Data is the request's data segment: a setxattr value, or the encoded
	// xattr map of a create. It is not part of the front.
	Data []byte
}

// RequestForward is MClientRequestForward: the MDS forwarded the request to
// another rank. The TID is in the Messenger header. Native MDSs always set
// MustResend; resending is the caller's decision.
type RequestForward struct {
	DestinationMDS int32
	Forward        int32
	MustResend     bool
}

// ReplyHead is ceph_mds_reply_head. Result is the signed wire code (Linux
// numbering). Safe distinguishes an unsafe (not yet journaled) reply from the
// safe one; IsDentry/IsTarget select trace records.
type ReplyHead struct {
	Op                       uint32
	Result                   int32
	MDSMapEpoch              uint32
	Safe, IsDentry, IsTarget bool
}

// ClientReply is one MClientReply with its raw trace, extra and snap blobs.
type ClientReply struct {
	ReplyHead
	Trace, Extra, Snap []byte
}

// Pinned Ceph v20.2.4 include/ceph_fs.h request and directory flags and operations.
const (
	// RequestFlagReplay marks a replayed request.
	RequestFlagReplay = 1
	// RequestFlagAsync requests asynchronous handling.
	RequestFlagAsync = 4
	// ReaddirReplyBitflags selects the bitflag reply layout.
	ReaddirReplyBitflags = 1
	// ReaddirFragEnd marks the end of a directory fragment.
	ReaddirFragEnd = 1
	// ReaddirFragComplete marks a complete directory fragment.
	ReaddirFragComplete = 1 << 8
	// ReaddirHashOrder reports hash ordering.
	ReaddirHashOrder = 1 << 9
	// ReaddirOffsetHash reports hash offsets.
	ReaddirOffsetHash = 1 << 10
	// OpGetVxattr requests a virtual extended attribute.
	OpGetVxattr uint32 = 0x00106
	// OpReaddirSnapdiff lists snapshot differences.
	OpReaddirSnapdiff uint32 = 0x01404
	// OpFileBlockdiff requests file block differences.
	OpFileBlockdiff uint32 = 0x01405
)
