package maps

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodeOSDMessage writes MOSDMap 4/3 for an accepting OSD role
// (daemon/osd, "Client operation traffic at an accepting OSD"): the
// FSID, the incremental and full maps in ascending epoch order, the
// cluster_osdmap_trim_lower_bound (OldestMap) and newest_map bounds, and
// the always-empty gap_removed_snaps map. Each blob is the consumer's
// OSDMap or OSDMap::Incremental encoding, carried unchanged.
//
// A pinned Tentacle MOSDMap::encode_payload writes 4/3 when the maps were
// encoded for the receiver's significant features; otherwise it decodes
// and re-encodes them, and to a receiver without PGID64, PGPOOL3 or OSDENC
// it writes the older 1/1 or 2/2 forms. Re-encoding is the consumer's
// (it encodes its maps for the session's negotiated features, which the
// role reports), and the older forms are refused by the caller.
// Layout source: Ceph 20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964,
// src/messages/MOSDMap.h; no LGPL-2.1 source is copied.
func EncodeOSDMessage(m cephmaps.OSDMessage, limit uint32) (message.Message, error) {
	limit = codec.Limit(limit)
	if m.FSID == (ceph.FSID{}) || m.OldestMap > m.NewestMap || len(m.FullMaps)+len(m.IncrementalMaps) > MaxOSDMapBlobs {
		return message.Message{}, message.ErrFrame
	}
	size := uint64(message.HeaderSize + 16 + 4 + 4 + 12)
	for _, blobs := range [][]cephmaps.OSDBlob{m.IncrementalMaps, m.FullMaps} {
		var previous uint32
		for _, b := range blobs {
			if b.Epoch == 0 || b.Epoch <= previous || len(b.Data) == 0 {
				return message.Message{}, message.ErrFrame
			}
			previous = b.Epoch
			size += 8 + uint64(len(b.Data))
			if size > uint64(limit) {
				return message.Message{}, wire.ErrLimit
			}
		}
	}
	e := wire.Encoder{Data: make([]byte, 0, size-message.HeaderSize)}
	e.Raw(m.FSID[:])
	for _, blobs := range [][]cephmaps.OSDBlob{m.IncrementalMaps, m.FullMaps} {
		e.U32(uint32(len(blobs)))
		for _, b := range blobs {
			e.U32(b.Epoch)
			e.Bytes(b.Data)
		}
	}
	e.U32(m.OldestMap)
	e.U32(m.NewestMap)
	e.U32(0)
	return message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 3, Priority: 127, Front: e.Data}, nil
}
