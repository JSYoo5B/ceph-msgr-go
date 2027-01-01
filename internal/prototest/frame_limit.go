package prototest

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// CheckFrameLimit requires a valid encoding exactly at the complete frame
// limit and a size error one byte below it, including the message header.
func CheckFrameLimit(t *testing.T, name string, encode func(uint32) (message.Message, error)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		m, err := encode(1 << 20)
		if err != nil {
			t.Fatal(name, err)
		}
		limit := m.FrameSize()
		if limit != message.HeaderSize+uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)) {
			t.Fatalf("%s: frame size %d", name, limit)
		}
		got, err := encode(uint32(limit))
		if err != nil {
			t.Errorf("%s: a message of exactly the %d-byte limit was refused: %v", name, limit, err)
		} else if got.FrameSize() != limit {
			t.Errorf("%s: frame of %d bytes at the limit, %d unbounded", name, got.FrameSize(), limit)
		}
		if _, err := encode(uint32(limit) - 1); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("%s: a message one byte over the %d-byte limit: %v", name, limit-1, err)
		}
	})
}
