package osd

import "github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"

// The daemon roles convert their OSD requests and replies and OSDMap batches with this package's conversions, which it installs before
// any of them can run.
func init() {
	clientconv.SetOSD(clientconv.OSD[Operation, Reply, MapBatch]{
		Operation: wireOperation, RequestOperation: requestOperation, Outputs: (*Reply).fillOutputs, Reply: publicOSDReply, MapBatch: publicOSDMapBatch,
	})
}
