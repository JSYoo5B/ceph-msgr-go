package osd

import (
	"errors"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently implemented from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:549-553,660-666,
// osdc/Objecter.h:623-650 and osd/PrimaryLogPG.cc:5533-5711. These sources
// carry LGPL-2.1 notices; no upstream implementation is copied.

// ChecksumResult is the union echoed by the OSD. The result's outer Length
// may be shortened at EOF or, for a whole-object request, set to the object
// size. A proxy keeps the requested length.
// Raw data contains a count and little-endian digests.
type ChecksumResult struct {
	ChunkSize uint32
	Type      uint8
}

func validateChecksumOperation(op Operation, limit uint32) error {
	width := checksumWidth(op.Checksum.Type)
	if op.Flags&^OpFadviseMask != 0 || width == 0 {
		return cephosd.ErrOperation
	}
	if width == 4 && op.Checksum.Seed > math.MaxUint32 {
		return ErrRequest
	}
	if op.Checksum.WholeObject {
		// The OSD refuses a chunk size without a length.
		if op.Offset != 0 || op.Length != 0 || op.Checksum.ChunkSize != 0 || len(op.Data) != 0 {
			return ErrRequest
		}
		if checksumReplyBytes(op) > uint64(limit) {
			return wire.ErrLimit
		}
		return nil
	}
	if op.Length == 0 || op.Offset > math.MaxUint64-op.Length || len(op.Data) != 0 {
		return ErrRequest
	}
	if op.Checksum.ChunkSize != 0 && op.Length%uint64(op.Checksum.ChunkSize) != 0 {
		return ErrRequest
	}
	// Bound server work as well as receipt allocation. Only WholeObject
	// selects the unbounded shorthand (offset=length=0).
	if op.Length > uint64(limit) || checksumReplyBytes(op) > uint64(limit) || limit < 4 {
		return wire.ErrLimit
	}
	return nil
}

func checksumReplyBytes(op Operation) uint64 {
	count := uint64(1)
	if op.Checksum.ChunkSize != 0 {
		count = op.Length / uint64(op.Checksum.ChunkSize)
	}
	return 4 + checksumWidth(op.Checksum.Type)*count
}

func encodeChecksumUnion(e *wire.Encoder, op Operation) {
	e.U64(op.Offset)
	e.U64(op.Length)
	e.U32(op.Checksum.ChunkSize)
	e.U8(op.Checksum.Type)
	e.Raw(make([]byte, 7))
}

func decodeChecksumUnion(d *wire.Decoder) (uint64, uint64, ChecksumResult) {
	offset, length := d.U64(), d.U64()
	result := ChecksumResult{ChunkSize: d.U32(), Type: d.U8()}
	for _, b := range d.Raw(7) {
		if b != 0 {
			d.Fail(message.ErrFrame)
		}
	}
	return offset, length, result
}

func checksumWidth(algorithm uint8) uint64 {
	switch algorithm {
	case cephosd.ChecksumXXHash32, cephosd.ChecksumCRC32C:
		return 4
	case cephosd.ChecksumXXHash64:
		return 8
	default:
		return 0
	}
}

func encodeChecksumData(input cephosd.ChecksumInput) []byte {
	e := wire.Encoder{}
	if checksumWidth(input.Type) == 8 {
		e.U64(input.Seed)
	} else {
		e.U32(uint32(input.Seed))
	}
	return e.Data
}

// DecodeChecksum decodes the algorithm-sized count and values without allocating from
// an unchecked wire count. Empty data means the server skipped an EOF read.
func DecodeChecksum(algorithm uint8, data []byte) ([]uint64, error) {
	n, err := checksumCount(algorithm, data)
	if err != nil || len(data) == 0 {
		return nil, err
	}
	d := wire.NewDecoderLimit(data, uint32(len(data)))
	d.U32() // validated count
	width := checksumWidth(algorithm)
	values := make([]uint64, n)
	for i := range values {
		if width == 8 {
			values[i] = d.U64()
		} else {
			values[i] = uint64(d.U32())
		}
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	return values, nil
}

// Values have a fixed width. Validate their framing without allocating
// or reading every digest before the complete reply is accepted.
func checksumCount(algorithm uint8, data []byte) (int, error) {
	width := checksumWidth(algorithm)
	if width == 0 {
		return 0, cephosd.ErrOperation
	}
	if len(data) == 0 {
		return 0, nil
	}
	if uint64(len(data)) > math.MaxUint32 {
		return 0, wire.ErrLimit
	}
	d := wire.NewDecoderLimit(data, uint32(len(data)))
	n := d.Count(uint32(width), math.MaxUint32)
	d.Raw(uint32(n) * uint32(width))
	return n, d.Done()
}

// validateChecksumReply checks the echoed operation and its permitted output.
func validateChecksumReply(requested Operation, reply OperationResult, policy outputPolicy) error {
	success := policy.success
	if !success && (len(reply.Data) != 0 || reply.PayloadLength != 0) {
		return errFailedOutput
	}
	if requested.Code != ceph.OSDOpChecksum || checksumWidth(requested.Checksum.Type) == 0 {
		return cephosd.ErrOperation
	}
	if reply.Code != ceph.OSDOpChecksum || reply.Offset != requested.Offset || !requested.Checksum.WholeObject && reply.Length > requested.Length || reply.Checksum.ChunkSize != requested.Checksum.ChunkSize || reply.Checksum.Type != requested.Checksum.Type || reply.TruncateSize != 0 || reply.TruncateSequence != 0 || uint64(reply.PayloadLength) != uint64(len(reply.Data)) || uint64(reply.PayloadLength) > checksumReplyBytes(requested) {
		return errors.New("OSD checksum reply differs from submitted extent or budget")
	}
	if !success {
		return nil
	}
	if requested.Checksum.WholeObject {
		return validateWholeObjectChecksum(requested, reply)
	}
	// do_checksum returns immediately with the original union and no output
	// when offset >= size. The raw union/data distinguish that EOF case.
	if reply.PayloadLength == 0 {
		if reply.Length != requested.Length {
			return errors.New("OSD empty checksum changed requested length")
		}
		return nil
	}
	// Positive bounded requests never produce a zero-length counted result:
	// EOF exits before encoding a count, keeping the original request length.
	if reply.Length == 0 {
		return errors.New("OSD counted checksum has zero returned length")
	}
	values, err := checksumCount(requested.Checksum.Type, reply.Data)
	if err != nil {
		return err
	}
	count := uint64(1)
	if requested.Checksum.ChunkSize != 0 {
		chunk := uint64(requested.Checksum.ChunkSize)
		if reply.Length%chunk != 0 {
			return errors.New("OSD checksum trimmed length is not chunk aligned")
		}
		count = reply.Length / chunk
	}
	// A proxy keeps the requested extent even when EOF trimmed whole chunks.
	n := uint64(values)
	if n != count && (reply.Length != requested.Length || n == 0 || n > count) {
		return errors.New("OSD checksum value count differs from returned extent")
	}
	return nil
}

// validateWholeObjectChecksum checks successful whole-object output. The OSD
// replaces the zero length with the object size before it reads, so an echoed
// length has no request bound. It always encodes a count: one for an object
// with data and zero for an empty one. A proxy echoes length zero with either.
func validateWholeObjectChecksum(requested Operation, reply OperationResult) error {
	if reply.PayloadLength == 0 {
		return errors.New("OSD whole-object checksum lacks its value count")
	}
	values, err := checksumCount(requested.Checksum.Type, reply.Data)
	if err != nil {
		return err
	}
	if values > 1 || values == 0 && reply.Length != 0 {
		return errors.New("OSD whole-object checksum value count differs from the object")
	}
	return nil
}
