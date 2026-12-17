package mds

// RequestArgsBytes is sizeof(union ceph_mds_request_args) (packed; the
// setattr member is the largest).
const RequestArgsBytes = 56

// RequestFlagWantDentry is CEPH_MDS_FLAG_WANT_DENTRY of a request's flags.
const RequestFlagWantDentry = 2

// Metadata operation codes (CEPH_MDS_OP_*).
const (
	OpLookup       uint32 = 0x00100
	OpGetattr      uint32 = 0x00101
	OpLookupHash   uint32 = 0x00102
	OpLookupParent uint32 = 0x00103
	OpLookupIno    uint32 = 0x00104
	OpLookupName   uint32 = 0x00105
	OpSetxattr     uint32 = 0x01105
	OpRmxattr      uint32 = 0x01106
	OpSetlayout    uint32 = 0x01107
	OpSetattr      uint32 = 0x01108
	OpSetFileLock  uint32 = 0x01109
	OpGetFileLock  uint32 = 0x00110
	OpSetDirLayout uint32 = 0x0110a
	OpMknod        uint32 = 0x01201
	OpLink         uint32 = 0x01202
	OpUnlink       uint32 = 0x01203
	OpRename       uint32 = 0x01204
	OpMkdir        uint32 = 0x01220
	OpRmdir        uint32 = 0x01221
	OpSymlink      uint32 = 0x01222
	OpCreate       uint32 = 0x01301
	OpOpen         uint32 = 0x00302
	OpReaddir      uint32 = 0x00305
	OpLookupSnap   uint32 = 0x00400
	OpMksnap       uint32 = 0x01400
	OpRmsnap       uint32 = 0x01401
	OpLssnap       uint32 = 0x00402
	OpRenamesnap   uint32 = 0x01403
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
