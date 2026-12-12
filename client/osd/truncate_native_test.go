package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"os"
	"testing"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func nativeTruncateReply(t *testing.T, name string) osdproto.Reply {
	t.Helper()
	segment := func(s string) []byte {
		p, err := os.ReadFile("../../internal/proto/osd/testdata/" + name + "." + s + ".hex")
		if err != nil {
			t.Fatal(err)
		}
		return osdOmapLiteral(t, string(p))
	}
	m, err := transport.DecodeMessage(transport.Frame{Tag: transport.Message, Segments: [][]byte{segment("header"), segment("front"), nil, segment("data")}})
	if err != nil {
		t.Fatal(err)
	}
	r, err := osdproto.DecodeReply(m, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// The fresh native replies with truncate fields (a clipped READ, a trimmed
// old WRITE and a no-op sequenced TRUNCATE) pass the public reply check for
// their requests, and fail it when the request carried other truncate fields.
func TestOSDTruncateFieldNativeRepliesValidate(t *testing.T) {
	request := func(op osdproto.Operation) osdproto.Request {
		return osdproto.Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "trunc-codec",
			Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: []osdproto.Operation{op}}
	}
	for _, tc := range []struct {
		name string
		op   osdproto.Operation
	}{
		{"truncate-native-reply-v6-read-clipped", osdproto.Operation{Code: ceph.OSDOpRead, Offset: 4, Length: 12, TruncateSize: 10, TruncateSequence: 3}},
		{"truncate-native-reply-v6-write-trimmed", osdproto.Operation{Code: ceph.OSDOpWrite, Offset: 8, Length: 8, Data: []byte("truncate"), TruncateSize: 10, TruncateSequence: 2}},
		{"truncate-native-reply-v6-trunc-noop", osdproto.Operation{Code: ceph.OSDOpTruncate, Offset: 10, TruncateSize: 10, TruncateSequence: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := nativeTruncateReply(t, tc.name)
			if err := osdproto.ValidateReply(request(tc.op), r, false); err != nil {
				t.Fatal("native truncate-field reply refused", err)
			}
			other := tc.op
			other.TruncateSequence++
			if err := osdproto.ValidateReply(request(other), r, false); err == nil {
				t.Fatal("native reply accepted for another truncate sequence")
			}
			if tc.op.Code != ceph.OSDOpTruncate {
				plain := tc.op
				plain.TruncateSize, plain.TruncateSequence = 0, 0
				if err := osdproto.ValidateReply(request(plain), r, false); err == nil {
					t.Fatal("native reply accepted for a request without truncate fields")
				}
			}
		})
	}
}
