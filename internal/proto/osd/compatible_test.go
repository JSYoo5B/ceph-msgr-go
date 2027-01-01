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

func TestCompatibleOSDFronts(t *testing.T) {
	block, err := EncodeBackoff(backoffRange(), 0)
	if err != nil {
		t.Fatal(err)
	}
	// A zero presence byte represents an absent core hint in both reply layouts.
	t.Run("reply6", func(t *testing.T) {
		checkFront(t, oracleReply(t, "reply-v6-success"), 6, DecodeReply, func(r *Reply) *[]byte { return &r.RawFront })
	})
	t.Run("reply8", func(t *testing.T) {
		checkFront(t, syntheticReplyV8(0, false), 9, DecodeReplyV8, func(r *Reply) *[]byte { return &r.RawFront })
	})
	t.Run("watch", func(t *testing.T) {
		checkFront(t, watchEventInput(cephosd.WatchEventNotify, []byte("a"), nil), 4, DecodeWatchEvent, func(r *WatchEvent) *[]byte { return &r.RawFront })
	})
	t.Run("backoff", func(t *testing.T) {
		checkFront(t, block, 2, DecodeBackoff, func(r *Backoff) *[]byte { return &r.RawFront })
	})
}

func checkFront[T any](t *testing.T, m message.Message, next uint16, decode func(message.Message, uint32) (T, error), raw func(*T) *[]byte) {
	t.Helper()
	want, err := decode(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	known := m.Version
	m.Version = next
	m.Front = append(bytes.Clone(m.Front), 0)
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
	m.Front = m.Front[:len(m.Front)-2]
	if _, err := decode(m, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated known field: %v", err)
	}
}
