package mds

import (
	"bytes"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

// FuzzDecodePeerMessage feeds arbitrary fronts to every cache and migrator
// decoder: a front a decoder accepts must re-encode to the same bytes, so
// nothing is accepted that the encoders could not have written.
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
		m := msgr.MessageData{Type: typ, Version: h[0], CompatVersion: h[1], Transaction: 9, Front: front}
		p, known, err := DecodePeerMessage(m, 1<<16)
		if !known || err != nil {
			return
		}
		again, err := EncodePeerMessage(p, 1<<16)
		if err != nil || !bytes.Equal(again.Front, front) || again.Transaction != 9 || again.Type != typ {
			t.Fatalf("type %#x: accepted front does not re-encode: %v", typ, err)
		}
	})
}
