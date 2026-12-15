package osd_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
)

// An accepted peer can present a numeric OSD ID different from the one
// in its ticket. Check the binding before using that ID in map or caps checks.
func ExampleClusterIdentity() {
	peer := osd.ClusterIdentity{Entity: "osd.4", PeerID: 7, IdentityBound: false}
	if !peer.IdentityBound {
		fmt.Printf("reject %s claiming osd.%d\n", peer.Entity, peer.PeerID)
		return
	}
	// Output:
	// reject osd.4 claiming osd.7
}
