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
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:252,
// osdc/Objecter.h:614-617,3404-3422, osd/PrimaryLogPG.cc:6168-6196,
// os/memstore/MemStore.cc:335-368 and os/bluestore/BlueStore.cc:13167-13266.
// LGPL-2.1 sources; no upstream implementation is copied.

// MapExtInput is a local output budget of at least four bytes; no budget is
// sent to the server, which neither pages nor truncates its reply, and output
// over budget fails the session.
//
// MAPEXT is a standalone read at the caller's snapshot of a nonempty,
// non-overflowing interval; a zero length is refused because the pinned
// backends encode it differently. The OSD rejects EC and returns the store's
// fiemap as an ordered map<u64,u64>. Logical ranges are store-specific:
// MemStore reports one range clipped to the object size and BlueStore its
// allocated extents clipped to the interval, so neither is physical usage.
// The decoder rejects empty, overflowing, unordered or overlapping ranges and
// ranges outside the submitted interval; adjacent ranges stay distinct.
// Compound MAPEXT is refused: native clients send it alone and its staged
// versus committed view is uncharacterized.
type MapExtInput struct{ MaxOutputBytes uint32 }

func validateMapExtOperation(op Operation, limit uint32) error {
	if op.Flags != 0 {
		return cephosd.ErrOperation
	}
	if op.Length == 0 || op.Offset > math.MaxUint64-op.Length || op.Version != 0 || len(op.Data) != 0 || op.Xattr != (XattrInput{}) || !omapInputEmpty(op.Omap) || op.Class != (ClassInput{}) || op.AllocHint != (AllocHintInput{}) || op.Snap != 0 || op.ListSnaps != (ListSnapsInput{}) || op.ListWatchers != (ListWatchersInput{}) || op.MapExt.MaxOutputBytes < 4 || op.MapExt.MaxOutputBytes > limit {
		return ErrRequest
	}
	return nil
}

// DecodeMapExt reads the ordered map<uint64_t,uint64_t> emitted by fiemap.
// Extents are logical allocated ranges, not physical locations or object data.
// Adjacent extents are legal; duplicate, overlapping or empty ranges are not.
func DecodeMapExt(data []byte) ([]cephosd.Extent, error) {
	if uint64(len(data)) > math.MaxUint32 {
		return nil, wire.ErrLimit
	}
	d := wire.NewDecoderLimit(data, uint32(len(data)))
	n := d.Count(16, math.MaxUint32)
	extents := make([]cephosd.Extent, n)
	var previousEnd uint64
	for i := range extents {
		e := cephosd.Extent{Offset: d.U64(), Length: d.U64()}
		if e.Length == 0 || e.Offset > math.MaxUint64-e.Length || i > 0 && e.Offset < previousEnd {
			d.Fail(message.ErrFrame)
		}
		extents[i] = e
		previousEnd = e.Offset + e.Length
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	return extents, nil
}

// validateMapExtReply retains the requested extent union, bounds output and
// verifies that every returned logical range lies inside the requested range.
func validateMapExtReply(requested Operation, reply OperationResult, policy outputPolicy) error {
	success := policy.success
	if !success && (len(reply.Data) != 0 || reply.PayloadLength != 0) {
		return errFailedOutput
	}
	if requested.Code != ceph.OSDOpMapExt {
		return cephosd.ErrOperation
	}
	if reply.Code != ceph.OSDOpMapExt || reply.Offset != requested.Offset || reply.Length != requested.Length || reply.TruncateSize != 0 || reply.TruncateSequence != 0 || reply.Xattr != (cephosd.XattrResult{}) || reply.Class != (cephosd.ClassResult{}) || reply.AllocHint != (AllocHintInput{}) || reply.Snap != 0 || uint64(len(reply.Data)) != uint64(reply.PayloadLength) || reply.PayloadLength > requested.MapExt.MaxOutputBytes {
		return errors.New("OSD extent map reply differs from request or budget")
	}
	if !success {
		if reply.PayloadLength != 0 {
			return errors.New("OSD failed extent map returned output")
		}
		return nil
	}
	extents, err := DecodeMapExt(reply.Data)
	if err != nil {
		return err
	}
	for _, e := range extents {
		if e.Offset < requested.Offset || e.Offset-requested.Offset > requested.Length || e.Length > requested.Length-(e.Offset-requested.Offset) {
			return errors.New("OSD extent map range exceeds requested extent")
		}
	}
	return nil
}
