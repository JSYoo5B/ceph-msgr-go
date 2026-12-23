package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// XattrResult preserves the packed reply union. NameLength is an echoed
// length, not a returned name. For GetXattr, ValueLength is the value length
// when the OSD that answers read the attribute itself; a duplicate reply or a
// proxied read leaves it zero, and an -EOVERFLOW write-reply bound keeps it
// after clearing the output. Operation Data retains raw values or the encoded GetXattrs map;
// this layer does not normalize names or interpret that map as storage policy.
type XattrResult struct {
	NameLength, ValueLength      uint32
	ComparisonOp, ComparisonMode uint8
}
