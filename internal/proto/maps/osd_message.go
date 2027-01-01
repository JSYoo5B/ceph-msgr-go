package maps

import (
	"bytes"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

const osdMapMessage uint16 = 41

// MaxOSDMapBlobs bounds the aggregate number of full and incremental map
// entries in one message, independently of the total byte limit.
const MaxOSDMapBlobs = 4096

// DecodeOSDMessage reads MOSDMap 4/3, compatible extensions and the older 1/1 envelope.
// The client offers PGPOOL3 and OSDENC together to avoid the unsupported
// intermediate 2/2 layout.
// Reference: Ceph 20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964,
// src/messages/MOSDMap.h. Its LGPL-2.1 source is not copied here.
func DecodeOSDMessage(m message.Message, limit uint32) (decoded cephmaps.OSDMessage, decodeErr error) {
	defer codec.WrapDecode("OSDMessage", &decodeErr)
	var result cephmaps.OSDMessage
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(41)+uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)) > uint64(limit) {
		return result, wire.ErrLimit
	}
	if m.Type != osdMapMessage || len(m.Middle) != 0 || len(m.Data) != 0 {
		return result, message.ErrFrame
	}
	result.RawFront = bytes.Clone(m.Front)
	if m.Version == 1 && m.CompatVersion != 1 || m.Version == 4 && m.CompatVersion != 3 || m.Version != 1 && codec.Compatible(m, 4, 4) != nil {
		return result, wire.ErrVersion
	}
	d := wire.NewDecoderLimit(result.RawFront, limit)
	copy(result.FSID[:], d.Raw(16))
	result.IncrementalMaps = decodeOSDBlobs(d, MaxOSDMapBlobs)
	result.FullMaps = decodeOSDBlobs(d, MaxOSDMapBlobs-uint32(len(result.IncrementalMaps)))
	if m.Version >= 4 {
		result.OldestMap, result.NewestMap = d.U32(), d.U32()
		// The obsolete gap_removed_snaps map is always encoded as an empty
		// map by Tentacle. Preserve its count in RawFront; never skip a
		// nonempty payload whose snapshot schema this codec does not support.
		if d.U32() != 0 {
			d.Fail(fmt.Errorf("%w: nonempty OSD map removed-snapshot payload", wire.ErrVersion))
		}
		if result.OldestMap > result.NewestMap {
			d.Fail(message.ErrFrame)
		}
	}
	if result.FSID == (ceph.FSID{}) {
		d.Fail(message.ErrFrame)
	}
	if err := codec.FinishFront(d, m.Version, 4); err != nil {
		return cephmaps.OSDMessage{}, err
	}
	return result, nil
}

func decodeOSDBlobs(d *wire.Decoder, maximum uint32) []cephmaps.OSDBlob {
	n := d.Count(8, maximum) // epoch + byte-length prefix, before allocation.
	if n == 0 {
		return nil
	}
	result := make([]cephmaps.OSDBlob, 0, n)
	var previous uint32
	for i := 0; i < n && d.Err() == nil; i++ {
		blob := cephmaps.OSDBlob{Epoch: d.U32(), Data: d.Bytes()}
		if blob.Epoch == 0 || blob.Epoch <= previous || len(blob.Data) == 0 {
			d.Fail(message.ErrFrame)
		}
		if d.Err() != nil {
			break
		}
		result = append(result, blob)
		previous = blob.Epoch
	}
	return result
}
