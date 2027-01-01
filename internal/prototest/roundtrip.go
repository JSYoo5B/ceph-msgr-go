package prototest

import (
	"bytes"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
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
		if _, err := dec(m, limit-1); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("%s: decoded above its frame limit: got %v, want ErrLimit", name, err)
		}
	} else if _, err := enc(v, limit-1); !errors.Is(err, wire.ErrLimit) {
		t.Errorf("%s: encoded above its frame limit: got %v, want ErrLimit", name, err)
	}
	got, err := enc(v, limit)
	if err != nil {
		t.Errorf("%s: re-encode: %v", name, err)
		return
	}
	if got.Type != m.Type || got.Version != m.Version || got.CompatVersion != m.CompatVersion || got.Priority != m.Priority ||
		!bytes.Equal(got.Middle, m.Middle) || !bytes.Equal(got.Data, m.Data) || !bytes.Equal(got.Front, m.Front) {
		t.Errorf("%s: encoded %+v, native %+v", name, got, m)
	}
}
