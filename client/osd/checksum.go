package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// Checksum reads CRC32C, xxHash32, or xxHash64 checksums from an explicitly
// targeted object at ReadSnapshot (zero selects the head). It must be the sole
// operation, without flags or a write SnapContext. Length must be positive and
// bounded; implicit whole-object reads are unsupported.
const Checksum Opcode = Opcode(ceph.OSDOpChecksum)

const (
	ChecksumXXHash32 uint8 = osdproto.ChecksumXXHash32
	ChecksumXXHash64 uint8 = osdproto.ChecksumXXHash64
	ChecksumCRC32C   uint8 = osdproto.ChecksumCRC32C
)

// ChecksumInput selects a checksum algorithm and its seed.
// ChunkSize zero produces one checksum; otherwise Length must be a multiple
// of ChunkSize. CRC32C and xxHash32 require a seed fitting uint32; xxHash64
// accepts all uint64 values. Seeds use the algorithm's little-endian width.
type ChecksumInput struct {
	ChunkSize uint32
	Type      uint8
	Seed      uint64
}

// ChecksumResult preserves the echoed checksum union and decoded values.
// Values preserve raw Ceph digests, widened to uint64 for 32-bit algorithms. An empty
// slice with empty Data means the requested offset was at or past EOF.
type ChecksumResult struct {
	ChunkSize uint32
	Type      uint8
	Values    []uint64
}

func publicChecksum(result osdproto.ChecksumResult, data []byte) ChecksumResult {
	values, _ := osdproto.DecodeChecksum(result.Type, data) // the decoder checks count bounds; validation follows conversion
	return ChecksumResult{ChunkSize: result.ChunkSize, Type: result.Type, Values: values}
}
