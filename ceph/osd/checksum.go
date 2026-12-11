package osd

// Independently implemented from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:549-553,660-666,
// osdc/Objecter.h:623-650 and osd/PrimaryLogPG.cc:5533-5711. These sources
// carry LGPL-2.1 notices; no upstream implementation is copied.

// Checksum algorithms of CEPH_OSD_OP_CHECKSUM (CEPH_OSD_CHECKSUM_OP_TYPE_*).
const (
	ChecksumXXHash32 uint8 = 0
	ChecksumXXHash64 uint8 = 1
	ChecksumCRC32C   uint8 = 2
)
