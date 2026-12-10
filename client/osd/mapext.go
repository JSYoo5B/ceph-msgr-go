package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// MapExt reads logical allocated extents in Offset/Length. Length must be
// nonzero and Offset+Length must not overflow. This bounded subset permits a
// standalone read at ReadSnapshot (zero selects the head), without operation
// flags or a write SnapContext. It reports the store's logical
// allocation map; holes, physical locations and bytes require interpretation
// by the calling layer. Erasure-coded pools are unsupported.
const MapExt Opcode = Opcode(ceph.OSDOpMapExt)

// MapExtInput bounds accepted output, including the four-byte extent count.
// The budget is local; it is not a server-side limit or a pagination size.
type MapExtInput struct{ MaxOutputBytes uint32 }

func publicMapExt(data []byte) []Extent {
	extents, err := osdproto.DecodeMapExt(data)
	if err != nil {
		return nil
	}
	result := make([]Extent, len(extents))
	for i, e := range extents {
		result[i] = Extent{Offset: e.Offset, Length: e.Length}
	}
	return result
}
