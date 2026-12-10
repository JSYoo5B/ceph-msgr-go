package mds

import "github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"

// The MDS daemon role decodes MMDSMap itself and hands the consumer the same
// update this package delivers; it reads this conversion through
// clientconv.
func init() {
	clientconv.SetMDS(clientconv.MDS[MDSMapUpdate]{MapUpdate: publicMDSMap})
}
