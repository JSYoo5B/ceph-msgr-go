package mds

import (
	"bytes"
	"reflect"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// FuzzDecodePeerMessage feeds arbitrary fronts to every inter-rank
// decoder. Accepted fronts must round-trip byte for byte except for rank
// metrics v2 and v3, which preserve only the v1 fields.
func FuzzDecodePeerMessage(f *testing.F) {
	types := make([]uint16, 0, len(peerHeaders))
	for typ := range peerHeaders {
		types = append(types, typ)
	}
	slices.Sort(types)
	for _, p := range samplePeerMessages() {
		m, err := EncodePeerMessage(p, 0)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(uint8(slices.Index(types, m.Type)), m.Front)
	}
	f.Fuzz(func(t *testing.T, index uint8, front []byte) {
		typ := types[int(index)%len(types)]
		h := peerHeaders[typ]
		m := message.Message{Type: typ, Version: h[0], CompatVersion: h[1], Transaction: 9, Front: front}
		p, known, err := DecodePeerMessage(m, 1<<16)
		if !known || err != nil {
			return
		}
		again, err := EncodePeerMessage(p, 1<<16)
		if err != nil || again.Transaction != 9 || again.Type != typ {
			t.Fatalf("type %#x: accepted front does not re-encode: %v", typ, err)
		}
		if p.RankMetrics != nil && (front[0] == 2 || front[0] == 3) {
			got, known, err := DecodePeerMessage(again, 1<<16)
			if err != nil || !known || again.Front[0] != 1 || !reflect.DeepEqual(got.RankMetrics, p.RankMetrics) {
				t.Fatalf("metrics v%d: v1 round trip changed the decoded prefix: %v", front[0], err)
			}
		} else if !bytes.Equal(again.Front, front) {
			t.Fatalf("type %#x: re-encoded front differs", typ)
		}
	})
}
