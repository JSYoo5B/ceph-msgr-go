package osd

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// A read the OSD proxies to a manifest redirect target echoes the requested
// extent length with a shorter payload (observed live); a local read reports
// the payload length. Both are accepted; a payload above the request is not.
func TestOSDReadReplyAcceptsProxiedLengthEcho(t *testing.T) {
	input := Request{Object: "o", Hash: 3, Locator: cephosd.Locator{Pool: 7, Hash: -1}, Operations: []Operation{{Code: ceph.OSDOpRead, Length: 4096}}}
	reply := func(length uint64, payload int) Reply {
		data := make([]byte, payload)
		return Reply{Object: "o", PG: PG{Pool: 7, Seed: 3}, Operations: []OperationResult{{Code: ceph.OSDOpRead, Length: length, PayloadLength: uint32(payload), Data: data}}}
	}
	for _, tc := range []struct {
		length  uint64
		payload int
		ok      bool
	}{{23, 23, true}, {4096, 23, true}, {4096, 4096, true}, {100, 23, false}, {4096, 4097, false}} {
		err := ValidateReply(input, reply(tc.length, tc.payload), false)
		if (err == nil) != tc.ok {
			t.Fatalf("length %d payload %d: %v", tc.length, tc.payload, err)
		}
	}
}
