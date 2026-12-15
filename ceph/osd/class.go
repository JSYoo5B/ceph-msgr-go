package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// ClassResult preserves the echoed cls union. OutputLength is the method
// output length recorded by the OSD; it can exceed PayloadLength only when an
// -EOVERFLOW write-reply bound cleared the output.
type ClassResult struct {
	ClassLength, MethodLength, Argc uint8
	InputLength                     uint32
	OutputLength                    uint64
}
