package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// SparseReadResult preserves ordered allocated ranges and their
// concatenated bytes; holes are omitted. OperationResult.Data retains the
// original encoded map and byte buffer. Its Length is the returned byte count,
// or the requested length when the read was proxied to another object.
type SparseReadResult struct {
	Extents []Extent
	Data    []byte
}
