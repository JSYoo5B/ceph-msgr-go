package osd

// MaxSnap is CEPH_MAXSNAP, the largest snap id a request names.
const MaxSnap uint64 = ^uint64(0) - 2

// OldSnapContext is EOLDSNAPC (85) from include/rados.h, not a host errno,
// as a negative result: an OSD returns it before execution when a request
// orders snapshots and its SnapContext sequence is older than the object's.
// On Linux 85 is also ERESTART.
const OldSnapContext int32 = -85

// Extent is one object byte range: an offset and a length.
type Extent struct{ Offset, Length uint64 }
