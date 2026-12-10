package prototest

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// NativeRoundTrip reads the native vector m with dec and writes the
// decoded value back with enc, which must reproduce the native envelope and
// front. The MON-role side (dec when monDecodes, enc otherwise) must work
// exactly at the frame limit and refuse one byte below it.
func NativeRoundTrip[T any](t *testing.T, name string, m message.Message, monDecodes bool, dec func(message.Message, uint32) (T, error),
	enc func(T, uint32) (message.Message, error)) {
	t.Helper()
	limit := uint32(m.FrameSize())
	v, err := dec(m, limit+1)
	if err != nil {
		t.Errorf("%s: %v", name, err)
		return
	}
	if monDecodes {
		if _, err := dec(m, limit); err != nil {
			t.Errorf("%s: refused at its frame limit: %v", name, err)
		}
		if _, err := dec(m, limit-1); err == nil {
			t.Errorf("%s: decoded above its frame limit", name)
		}
	} else if _, err := enc(v, limit-1); err == nil {
		t.Errorf("%s: encoded above its frame limit", name)
	}
	got, err := enc(v, limit)
	if err != nil {
		t.Errorf("%s: re-encode: %v", name, err)
		return
	}
	if got.Type != m.Type || got.Version != m.Version || got.CompatVersion != m.CompatVersion || !bytes.Equal(got.Front, m.Front) {
		t.Errorf("%s: %d %d/%d %x, native %d %d/%d %x", name, got.Type, got.Version, got.CompatVersion, got.Front,
			m.Type, m.Version, m.CompatVersion, m.Front)
	}
}
