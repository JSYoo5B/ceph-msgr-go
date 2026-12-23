package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// ClassResult preserves the echoed cls union. OutputLength is the method
// output length only when the OSD that answers ran the method itself. A
// duplicate reply or a proxied method leaves it zero, and an -EOVERFLOW
// write-reply bound keeps it after clearing the output. Use PayloadLength for
// the size of the returned data.
type ClassResult struct {
	ClassLength, MethodLength, Argc uint8
	InputLength                     uint32
	OutputLength                    uint64
}
