package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// ListWatchers observes the committed head object's watcher registrations.
// It must be the only operation, without flags, ReadSnapshot or SnapContext.
// This observation neither registers a watch nor establishes its liveness.
const ListWatchers Opcode = Opcode(ceph.OSDOpListWatchers)

// ListWatchersInput bounds accepted output (at least 10 bytes for an empty
// listing). This is a local budget; the server receives no size restriction.
type ListWatchersInput struct{ MaxOutputBytes uint32 }

func publicWatchers(data []byte) []cephosd.Watcher {
	entries, err := osdproto.DecodeWatchers(data)
	if err != nil {
		return nil
	}
	return entries
}
