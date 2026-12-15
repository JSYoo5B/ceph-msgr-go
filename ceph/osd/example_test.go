package osd_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// The MON holds a message until it has committed PaxosVersion. Use the
// OSD's current map epoch even when requesting an earlier up_thru.
func ExampleOSDAlive() {
	currentEpoch := uint32(53)
	alive := osd.OSDAlive{PaxosVersion: uint64(currentEpoch), Want: 51}
	fmt.Println(alive.PaxosVersion, alive.Want)
	// Output:
	// 53 51
}
