package mds_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
)

// This illustration assumes Peer.Next returned a queued message from
// generation 3 and Peer.Identity now reports generation 4 after reconnect.
// On the same peer handle, compare generations before attributing an
// ordinary migration message to the current session. The consumer must
// separately check the source against its current rank map.
func ExamplePeerMessage() {
	received := mds.PeerMessage{Generation: 3}
	current := mds.PeerIdentity{Generation: 4}
	if received.Generation != current.Generation {
		fmt.Println("stale migration message")
		return
	}
	// Output:
	// stale migration message
}
