package maps

import (
	"errors"
	"testing"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestOSDMessageEncodeBoundsTheWholeMessage accepts an MOSDMap at exactly
// its 41-byte message header and front and refuses it one byte under.
func TestOSDMessageEncodeBoundsTheWholeMessage(t *testing.T) {
	m := cephmaps.OSDMessage{FSID: [16]byte{1}, OldestMap: 60, NewestMap: 80,
		IncrementalMaps: []cephmaps.OSDBlob{{Epoch: 79, Data: []byte("inc")}}, FullMaps: []cephmaps.OSDBlob{{Epoch: 80, Data: []byte("map")}}}
	encoded, err := EncodeOSDMessage(m, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	total := uint32(41 + len(encoded.Front) + len(encoded.Middle) + len(encoded.Data))
	if got, err := EncodeOSDMessage(m, total); err != nil || len(got.Front) != len(encoded.Front) {
		t.Fatal("at its size", total, err)
	}
	if _, err := EncodeOSDMessage(m, total-1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("one byte under its size", total, err)
	}
}
