package maps

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// OSDBlob retains one map's container epoch and opaque native encoding.
// Data borrows from the returned OSDMessage's owned RawFront.
type OSDBlob struct {
	Epoch uint32
	Data  []byte
}

// OSDMessage preserves a MOSDMap envelope without decoding or applying its
// nested OSDMap/Incremental objects. Each container is in ascending epoch order.
type OSDMessage struct {
	FSID ceph.FSID
	// OldestMap is Tentacle's cluster_osdmap_trim_lower_bound, not a promise
	// that the message contains the sender's entire retained history.
	// Both bounds are absent (zero) in the negotiated version-1 envelope.
	OldestMap, NewestMap uint32
	FullMaps             []OSDBlob
	IncrementalMaps      []OSDBlob
	RawFront             []byte
}
