package osd

// Independently implemented from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:549-553,660-666,
// osdc/Objecter.h:623-650 and osd/PrimaryLogPG.cc:5533-5711. These sources
// carry LGPL-2.1 notices; no upstream implementation is copied.

// Checksum algorithms of CEPH_OSD_OP_CHECKSUM (CEPH_OSD_CHECKSUM_OP_TYPE_*).
const (
	// ChecksumXXHash32 selects the XXHash32 digest.
	ChecksumXXHash32 uint8 = 0
	// ChecksumXXHash64 selects the XXHash64 digest.
	ChecksumXXHash64 uint8 = 1
	// ChecksumCRC32C selects the CRC32C digest.
	ChecksumCRC32C uint8 = 2
)

// ChecksumInput selects a checksum algorithm and its seed.
// ChunkSize zero produces one checksum; otherwise Length must be a multiple
// of ChunkSize. CRC32C and xxHash32 require a seed fitting uint32; xxHash64
// accepts all uint64 values. Seeds use the algorithm's little-endian width.
// Each chunk restarts from Seed. The OSD computes the hashes.
// At EOF a trimmed length misaligned to ChunkSize gives -EINVAL with
// the changed length. An offset at or past EOF succeeds with the original
// length and no output. A missing object can give aggregate -ENOENT and
// a zero per-operation result. Both results are preserved.
type ChecksumInput struct {
	ChunkSize uint32
	Type      uint8
	Seed      uint64
	// WholeObject requests one checksum over the object at whatever size it
	// has when the OSD runs the operation. Offset, Length and ChunkSize must
	// be zero. A zero Length without WholeObject is refused.
	//
	// The caller accepts the server's cost with this field. The OSD reads the
	// whole object into memory, up to its osd_max_object_size, and no client
	// limit lowers that. The client itself receives at most one digest.
	WholeObject bool
}
