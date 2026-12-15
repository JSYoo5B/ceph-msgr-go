package maps_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
)

// NewestMap can be ahead of the blobs in this envelope. Advancing the
// applied epoch to that value would skip updates. Check the next epoch
// before decoding and applying an incremental map.
func ExampleOSDMessage() {
	applied := uint32(40)
	msg := maps.OSDMessage{
		NewestMap:       44,
		IncrementalMaps: []maps.OSDBlob{{Epoch: 42}},
	}
	if updates := msg.IncrementalMaps; len(updates) > 0 && updates[0].Epoch > applied+1 {
		fmt.Println("need epoch", applied+1, "before", updates[0].Epoch)
	}
	fmt.Println("applied:", applied)
	// Output:
	// need epoch 41 before 42
	// applied: 40
}
