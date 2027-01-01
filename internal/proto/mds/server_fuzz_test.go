package mds

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// serverInboundHeaders lists each inbound type with the headers
// DecodeClientInbound admits.
var serverInboundHeaders = []struct {
	typ      uint16
	versions [][2]uint16
}{
	{ceph.ClientSessionMessage, [][2]uint16{{1, 1}, {7, 1}}},
	{ceph.ClientReconnectMessage, [][2]uint16{{5, 4}, {3, 3}}},
	{ceph.ClientReclaimMessage, [][2]uint16{{1, 1}}},
	{ceph.ClientRequestMessage, [][2]uint16{{6, 1}}},
	{ceph.ClientCapsMessage, [][2]uint16{{12, 1}}},
	{ceph.ClientCapReleaseMessage, [][2]uint16{{2, 1}}},
	{ceph.ClientLeaseMessage, [][2]uint16{{1, 1}}},
	{ceph.ClientMetricsMessage, [][2]uint16{{1, 1}}},
}

// FuzzDecodeClientInbound feeds arbitrary segments to every inbound decoder
// at each admitted header: an input a decoder accepts must re-encode to the
// same segments, so nothing is accepted that a pinned client encoder could
// not have written, and nothing panics or allocates past the frame.
func FuzzDecodeClientInbound(f *testing.F) {
	for _, in := range sampleInbound() {
		m := encodeInbound(f, in)
		for i, h := range serverInboundHeaders {
			for j, v := range h.versions {
				if h.typ == m.Type && v == [2]uint16{m.Version, m.CompatVersion} {
					f.Add(uint8(i), uint8(j), m.Transaction, m.Front, m.Middle, m.Data)
				}
			}
		}
	}
	f.Fuzz(func(t *testing.T, index, version uint8, tid uint64, front, middle, data []byte) {
		h := serverInboundHeaders[int(index)%len(serverInboundHeaders)]
		v := h.versions[int(version)%len(h.versions)]
		m := message.Message{Type: h.typ, Version: v[0], CompatVersion: v[1], Transaction: tid, Front: front, Middle: middle, Data: data}
		in, known, err := DecodeClientInbound(m, serverTestFeatures, 1<<16)
		if !known {
			t.Fatal("inbound type not known", h.typ)
		}
		if err != nil {
			return
		}
		again := encodeInbound(t, in)
		if again.Type != m.Type || again.Version != m.Version || again.CompatVersion != m.CompatVersion || again.Transaction != tid ||
			!bytes.Equal(again.Front, front) || !bytes.Equal(again.Middle, middle) || !bytes.Equal(again.Data, data) {
			t.Fatalf("type %#x %d/%d: accepted input does not re-encode", h.typ, v[0], v[1])
		}
	})
}
