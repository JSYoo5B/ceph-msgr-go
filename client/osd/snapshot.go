package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

const (
	// Rollback restores the head from the clone that covers
	// Operation.Snapshot, using the committed snapset. When no clone
	// covers that snap id, the OSD deletes the head (or leaves a whiteout
	// when clones remain) and still reports success. A snap id above the
	// object's snapset sequence only advances the version. It must be the
	// only operation in its request; the request's SnapContext still applies,
	// so a newer context first clones the pre-rollback head.
	Rollback Opcode = Opcode(ceph.OSDOpRollback)
	// ListSnapshots returns the object's clones and snapset sequence. It
	// must be the only operation, with a zero ReadSnapshot and no
	// SnapContext; the client sends CEPH_SNAPDIR itself.
	ListSnapshots Opcode = Opcode(ceph.OSDOpListSnaps)

	// HeadSnapshot is CEPH_NOSNAP: the head entry ID in a listing.
	HeadSnapshot uint64 = osdproto.NoSnap
	// MaxSnapshot is CEPH_MAXSNAP, the largest snap id a request names.
	MaxSnapshot uint64 = osdproto.MaxSnap
	// OldSnapContext is EOLDSNAPC (85) from include/rados.h, returned
	// before execution when OrderSnapshots is set and the SnapContext
	// sequence is older than the object's. On Linux 85 is also ERESTART.
	OldSnapContext int32 = osdproto.OldSnapContext
)

// SnapContext is the write SnapContext of a mutation request. Snapshots
// are nonzero, strictly descending and not above Sequence. The OSD clones the
// pre-write head when Snapshots[0] is newer than the object's snapset
// sequence; the clone ID is Sequence. The client does not allocate snap ids or
// compare them with the pool: a pool in pool-snapshot mode substitutes its
// own context on the server unless EnforceSnapContext is set.
type SnapContext struct {
	Sequence  uint64
	Snapshots []uint64
}

// ListSnapshotsInput bounds the listing output accepted from the OSD.
type ListSnapshotsInput struct{ MaxOutputBytes uint32 }

// SnapshotList is the decoded obj_list_snap_response_t. Clones keep the
// OSD's order; a head that is not a whiteout is the last entry with ID
// HeadSnapshot and no snapshots or overlap. Snapshots are ascending.
type SnapshotList struct {
	Sequence uint64
	Clones   []Clone
}

type Clone struct {
	ID        uint64
	Snapshots []uint64
	Overlap   []Extent
	Size      uint64
}

type Extent struct{ Offset, Length uint64 }

func publicSnapshotList(data []byte) SnapshotList {
	list, err := osdproto.DecodeSnapList(data)
	if err != nil {
		return SnapshotList{}
	}
	result := SnapshotList{Sequence: list.Seq, Clones: make([]Clone, len(list.Clones))}
	for i, c := range list.Clones {
		clone := Clone{ID: c.ID, Snapshots: c.Snaps, Size: c.Size, Overlap: make([]Extent, len(c.Overlap))}
		for j, e := range c.Overlap {
			clone.Overlap[j] = Extent{Offset: e.Offset, Length: e.Length}
		}
		result.Clones[i] = clone
	}
	return result
}
