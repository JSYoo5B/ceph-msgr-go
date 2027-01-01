package osd

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestKnownReplyVersionCompat(t *testing.T) {
	m := syntheticReplyV8(0, false)
	for _, compat := range []uint16{1, 2, 3, 8} {
		m.CompatVersion = compat
		if _, err := DecodeReplyV8(m, 0); err != nil {
			t.Fatalf("8/%d: %v", compat, err)
		}
	}
}

func TestCompatibleOSDFronts(t *testing.T) {
	block, err := EncodeBackoff(backoffRange(), 0)
	if err != nil {
		t.Fatal(err)
	}
	// Ceph 31ee520d41728d3c1e966ccd230db4b8df2fbafb, src/messages/MOSDOpReply.h
	// encode_payload and src/osd/osd_types.cc osd_core_hint_t::encode. The
	// presence byte precedes a 1/1 structure with two little-endian u16s.
	for name, hint := range map[string][]byte{
		"absent":  {0},
		"present": {1, 1, 1, 4, 0, 0, 0, 3, 0, 0x90, 0x1a},
	} {
		t.Run("reply6/"+name, func(t *testing.T) {
			checkFront(t, oracleReply(t, "reply-v6-success"), 6, hint, DecodeReply, func(r *Reply) *[]byte { return &r.RawFront })
		})
		t.Run("reply8/"+name, func(t *testing.T) {
			m := syntheticReplyV8(0, false)
			bad := m
			bad.Front = append(bytes.Clone(m.Front), hint...)
			if _, err := DecodeReplyV8(bad, 0); !errors.Is(err, message.ErrFrame) {
				t.Fatal("extra bytes at version 8", err)
			}
			checkFront(t, m, 9, hint, DecodeReplyV8, func(r *Reply) *[]byte { return &r.RawFront })
		})
	}
	t.Run("watch", func(t *testing.T) {
		checkFront(t, watchEventInput(cephosd.WatchEventNotify, []byte("a"), nil), 4, []byte{1}, DecodeWatchEvent, func(r *WatchEvent) *[]byte { return &r.RawFront })
	})
	t.Run("backoff", func(t *testing.T) {
		checkFront(t, block, 2, []byte{1}, DecodeBackoff, func(r *Backoff) *[]byte { return &r.RawFront })
	})
}

func checkFront[T any](t *testing.T, m message.Message, next uint16, tail []byte, decode func(message.Message, uint32) (T, error), raw func(*T) *[]byte) {
	t.Helper()
	want, err := decode(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	known := m.Version
	m.Version = next
	prefix := len(m.Front)
	m.Front = append(bytes.Clone(m.Front), tail...)
	got, err := decode(m, 0)
	*raw(&want) = m.Front
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("extended front: %v, got %+v, want %+v", err, got, want)
	}
	if _, err := decode(m, uint32(m.FrameSize()-1)); !errors.Is(err, wire.ErrLimit) {
		t.Fatalf("tail outside limit: %v", err)
	}
	bad := m
	bad.CompatVersion = known + 1
	if _, err := decode(bad, 0); !errors.Is(err, wire.ErrVersion) {
		t.Fatalf("compat: %v", err)
	}
	m.Front = m.Front[:prefix-1]
	if _, err := decode(m, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated known field: %v", err)
	}
}
