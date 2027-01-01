package mds

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// serverInboundHeaders lists each inbound type with the headers
// DecodeClientInbound admits.
var serverInboundHeaders = []struct {
	typ      uint16
	versions [][2]uint16
}{
	{ceph.ClientSessionMessage, [][2]uint16{{1, 1}, {7, 1}, {5, 1}}},
	{ceph.ClientReconnectMessage, [][2]uint16{{5, 4}, {3, 3}}},
	{ceph.ClientReclaimMessage, [][2]uint16{{1, 1}}},
	{ceph.ClientRequestMessage, [][2]uint16{{6, 1}, {5, 1}}},
	{ceph.ClientCapsMessage, [][2]uint16{{12, 1}, {11, 1}, {13, 1}}},
	{ceph.ClientCapReleaseMessage, [][2]uint16{{2, 1}}},
	{ceph.ClientLeaseMessage, [][2]uint16{{1, 1}}},
	{ceph.ClientMetricsMessage, [][2]uint16{{1, 1}}},
}

// FuzzDecodeClientInbound feeds arbitrary segments to every inbound decoder
// at each admitted header: an input a decoder accepts must re-encode to the
// same segments, so nothing is accepted that a pinned client encoder could
// not have written, and nothing panics or allocates past the frame.
func FuzzDecodeClientInbound(f *testing.F) {
	add := func(m message.Message) {
		for i, h := range serverInboundHeaders {
			for j, v := range h.versions {
				if h.typ == m.Type && v == [2]uint16{m.Version, m.CompatVersion} {
					f.Add(uint8(i), uint8(j), m.Transaction, m.Front, m.Middle, m.Data)
				}
			}
		}
	}
	for _, in := range sampleInbound() {
		add(encodeInbound(f, in))
	}
	open := cephmds.ClientSession{Version: 5, Op: cephmds.SessionRequestOpen, SupportedFeatures: ClientFeatures}
	add(encodeInbound(f, ClientInbound{Session: &open}))
	r := sampleRequest(3)
	r.FscryptAuth, r.FscryptFile = nil, nil
	add(reencodeInbound(f, ClientInbound{Request: r}, 5))
	add(reencodeInbound(f, sampleInbound()["caps-flush"], 11))
	id := uint64(0)
	add(EncodeCaps(cephmds.Caps{SubvolumeID: &id}, 0))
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
		again := reencodeInbound(t, in, m.Version)
		if again.Type != m.Type || again.Version != m.Version || again.CompatVersion != m.CompatVersion || again.Transaction != tid ||
			!bytes.Equal(again.Front, front) || !bytes.Equal(again.Middle, middle) || !bytes.Equal(again.Data, data) {
			t.Fatalf("type %#x %d/%d: accepted input does not re-encode", h.typ, v[0], v[1])
		}
	})
}
