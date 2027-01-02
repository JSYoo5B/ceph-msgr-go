package osd

import (
	"errors"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently implemented from LGPL-2.1 Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:257,
// osdc/Objecter.h:516-568,618-621 and osd/PrimaryLogPG.cc:5931-6024.
// No upstream implementation is copied.

// SparseReadInput bounds the entire encoded extent map and byte buffer. The
// budget is local and includes the two four-byte counts.
//
// The OSD clips the range at EOF and reads the store's allocated ranges of
// the head or of the object it resolves for the read snap (oi.soid, as for
// READ); MemStore reports the logical range with zero-filled holes and
// BlueStore its allocation map, neither of them physical extents. Extents must
// be nonempty, ordered, nonoverlapping and inside the request, and their sum
// must equal the byte count. Length reports this count locally and keeps the
// requested length on a proxied read. A failed operation
// keeps its union and returns no output. See ErasureReexecutedVector for
// compound restrictions on erasure-coded pools.
type SparseReadInput struct{ MaxOutputBytes uint32 }

func validateSparseReadOperation(op Operation, limit uint32) error {
	if op.Flags&^OpFadviseMask != 0 {
		return cephosd.ErrOperation
	}
	if op.Length == 0 || op.Offset > math.MaxUint64-op.Length || len(op.Data) != 0 {
		return ErrRequest
	}
	if op.Length > uint64(limit) || op.SparseRead.MaxOutputBytes < 8 || op.SparseRead.MaxOutputBytes > limit {
		return wire.ErrLimit
	}
	return nil
}

// DecodeSparseRead decodes a bounded map<uint64_t,uint64_t> followed by an
// encoded bufferlist. Every returned byte belongs to exactly one extent.
func DecodeSparseRead(data []byte) (cephosd.SparseReadResult, error) {
	return sparseRead(data, nil, 0)
}

// During validation check the requested range as the map is scanned.
// Materialize extents only when returning a fully accepted result.
func sparseRead(data []byte, requested *Operation, length uint64) (cephosd.SparseReadResult, error) {
	if uint64(len(data)) > math.MaxUint32 {
		return cephosd.SparseReadResult{}, wire.ErrLimit
	}
	d := wire.NewDecoderLimit(data, uint32(len(data)))
	n := d.Count(16, math.MaxUint32)
	var result cephosd.SparseReadResult
	if requested == nil {
		result.Extents = make([]cephosd.Extent, n)
	}
	var outside bool
	var end, total uint64
	for i := range n {
		e := cephosd.Extent{Offset: d.U64(), Length: d.U64()}
		if e.Length == 0 || e.Offset > math.MaxUint64-e.Length || i > 0 && e.Offset < end || e.Length > math.MaxUint64-total {
			d.Fail(message.ErrFrame)
		}
		if requested == nil {
			result.Extents[i] = e
		} else if e.Offset < requested.Offset || e.Offset-requested.Offset > requested.Length || e.Length > requested.Length-(e.Offset-requested.Offset) {
			outside = true
		}
		end = e.Offset + e.Length
		total += e.Length
	}
	result.Data = d.Bytes()
	if uint64(len(result.Data)) != total {
		d.Fail(message.ErrFrame)
	}
	if err := d.Done(); err != nil {
		return cephosd.SparseReadResult{}, err
	}
	if requested != nil {
		if !extentLengthMatches(*requested, length, uint64(len(result.Data))) {
			return cephosd.SparseReadResult{}, errors.New("OSD sparse read returned length differs from data")
		}
		if outside {
			return cephosd.SparseReadResult{}, errors.New("OSD sparse read range exceeds requested extent")
		}
	}
	return result, nil
}

// validateSparseReadReply checks the echoed operation and its permitted output.
func validateSparseReadReply(requested Operation, reply OperationResult, policy outputPolicy) error {
	success := policy.success
	if !success && (len(reply.Data) != 0 || reply.PayloadLength != 0) {
		return errFailedOutput
	}
	if requested.Code != ceph.OSDOpSparseRead {
		return cephosd.ErrOperation
	}
	if reply.Code != ceph.OSDOpSparseRead || reply.Offset != requested.Offset || reply.Length > requested.Length || reply.TruncateSize != 0 || reply.TruncateSequence != 0 || uint64(reply.PayloadLength) != uint64(len(reply.Data)) || reply.PayloadLength > requested.SparseRead.MaxOutputBytes {
		return errors.New("OSD sparse read reply differs from submitted extent or budget")
	}
	if !success {
		if reply.PayloadLength != 0 || reply.Length != requested.Length {
			return errors.New("OSD failed sparse read changed extent or returned output")
		}
		return nil
	}
	_, err := sparseRead(reply.Data, &requested, reply.Length)
	return err
}
