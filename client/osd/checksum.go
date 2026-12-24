package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// Checksum reads CRC32C, xxHash32, or xxHash64 checksums from an explicitly
// targeted object at ReadSnapshot (zero selects the head). It accepts Fadvise flags
// and can participate in validated compound requests. Length must be positive and
// bounded; implicit whole-object reads are unsupported.
const Checksum Opcode = Opcode(ceph.OSDOpChecksum)

// ChecksumResult preserves the echoed checksum union and decoded values.
// A proxy can echo the requested Length even when EOF reduced the number
// of chunks. Use len(Values) for the number of digests.
// Values preserve raw Ceph digests, widened to uint64 for 32-bit algorithms. An empty
// slice with empty Data means the requested offset was at or past EOF.
type ChecksumResult struct {
	ChunkSize uint32
	Type      uint8
	Values    []uint64
}

// publicChecksum decodes the checksum values from the operation data, which
// the codec's ChecksumResult keeps raw. Request validation is separate
// from this conversion and checks the reply against the operation.
func publicChecksum(result osdproto.ChecksumResult, data []byte) ChecksumResult {
	values, _ := osdproto.DecodeChecksum(result.Type, data)
	return ChecksumResult{ChunkSize: result.ChunkSize, Type: result.Type, Values: values}
}
