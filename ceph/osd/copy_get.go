package osd

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// CopyCursor starts at zero. Pass the returned cursor unchanged to
// continue a copy until all three sections are complete.
type CopyCursor struct {
	AttrComplete bool
	DataOffset   uint64
	DataComplete bool
	OmapOffset   string
	OmapComplete bool
}

// CopyGet requests one chunk. MaxBytes must be positive and leave room
// in the reply frame for attributes, request IDs and an extra OMAP entry.
type CopyGet struct {
	Cursor   CopyCursor
	MaxBytes uint32
}

// CopyReqID pairs a recent request with its object version.
type CopyReqID struct {
	ReqID   OSDReqID
	Version uint64
}

// CopyData is one object_copy_data_t response. Byte slices refer to the
// reply data. OmapData is empty or a counted sequence of key/value strings.
// Flags bits 0 and 1 mark valid data and OMAP digests respectively.
// ReturnCodes indexes ReqIDs. A missing object can still carry request IDs.
type CopyData struct {
	Size                           uint64
	ModificationTime               ceph.UTime
	Attributes                     map[string][]byte
	Data, OmapData                 []byte
	Cursor                         CopyCursor
	OmapHeader                     []byte
	Snapshots                      []uint64
	SnapshotSequence               uint64
	Flags, DataDigest, OmapDigest  uint32
	ReqIDs                         []CopyReqID
	TruncateSequence, TruncateSize uint64
	ReturnCodes                    map[uint32]int32
}
