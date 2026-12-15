package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// ScrubObject names an object in a scrub listing.
type ScrubObject struct {
	Name, Namespace string
	Snap            uint64
}
