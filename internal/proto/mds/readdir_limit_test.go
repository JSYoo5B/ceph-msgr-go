package mds

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestReaddirStopsAtFirstInvalidLease(t *testing.T) {
	var front wire.Encoder
	front.Struct(1, 1, make([]byte, 12)) // DirStat without distribution
	const entries = 1 << 14
	front.U32(entries)
	front.U16(0)
	// Enough for a name and two empty envelopes per entry, but no valid lease.
	front.Raw(make([]byte, 16*entries))
	allocated := alloctest.Bytes(3, func() {
		if _, err := DecodeReaddir(front.Data); !errors.Is(err, wire.ErrVersion) {
			t.Fatalf("first lease: %v", err)
		}
	})
	if allocated > 128<<10 {
		t.Fatalf("allocated %d bytes before decoding a single entry", allocated)
	}
}
