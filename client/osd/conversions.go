package osd

import "github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"

// The daemon roles convert their OSD requests and replies, backoff ranges and
// OSDMap batches with this package's conversions, which it installs before
// any of them can run.
func init() {
	clientconv.SetOSD(clientconv.OSD[Operation, Reply, PGCursor, MapBatch]{
		Operation: wireOperation, Reply: publicOSDReply, PGCursor: backoffCursor, MapBatch: publicOSDMapBatch,
	})
}
