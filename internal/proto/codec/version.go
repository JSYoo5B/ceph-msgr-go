package codec

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Compatible checks a client message with a declared compatibility version.
// The caller selects the oldest layout it can read and the newest it knows.
// Zero is reserved for messages with a separate, explicit header rule.
func Compatible(m message.Message, oldest, known uint16) error {
	if m.Version < oldest || m.CompatVersion == 0 || m.CompatVersion > m.Version || m.CompatVersion > known {
		return fmt.Errorf("%w: type %d header %d/%d, need version >= %d and compat 1..%d", wire.ErrVersion, m.Type, m.Version, m.CompatVersion, oldest, known)
	}
	return nil
}

// FinishFront checks the known prefix even when a compatible extension
// occupies the rest of the front. Other segments have their own bounds.
func FinishFront(d *wire.Decoder, version, known uint16) error {
	if version > known {
		return d.Err()
	}
	return d.Done()
}

// CheckFrame verifies the type, allowed segments and complete frame size.
func CheckFrame(m message.Message, h Header, limit uint32) error {
	if m.Type != h.Type || !h.Middle && len(m.Middle) != 0 || !h.Data && len(m.Data) != 0 {
		return message.ErrFrame
	}
	if m.FrameSize() > uint64(Limit(limit)) {
		return wire.ErrLimit
	}
	return nil
}

// ExactDecoder admits the specified header only. In particular, Ceph
// messages without a declared compat normally carry compat equal to version.
func ExactDecoder(m message.Message, h Header, limit uint32) (*wire.Decoder, error) {
	if err := CheckFrame(m, h, limit); err != nil {
		return nil, err
	}
	if m.Version != h.Version || m.CompatVersion != h.Compat {
		return nil, fmt.Errorf("%w: type %d header %d/%d, admitted %d/%d", wire.ErrVersion, h.Type, m.Version, m.CompatVersion, h.Version, h.Compat)
	}
	return wire.NewDecoderLimit(m.Front, Limit(limit)), nil
}

// ClientDecoder reads a declared range and compatible later fronts.
// Call FinishFront after reading the fields through h.Version.
func ClientDecoder(m message.Message, h Header, oldest uint16, limit uint32) (*wire.Decoder, error) {
	if err := CheckFrame(m, h, limit); err != nil {
		return nil, err
	}
	if err := Compatible(m, oldest, h.Version); err != nil {
		return nil, err
	}
	return wire.NewDecoderLimit(m.Front, Limit(limit)), nil
}

// AbortDecode clears a failed typed projection and reports the message
// name while preserving the underlying wire and protocol causes.
// Decoders that promise raw evidence on failure use WrapDecode instead.
func AbortDecode[T any](name string, result *T, err *error) {
	if *err == nil {
		return
	}
	var zero T
	*result = zero
	if errors.Is(*err, message.ErrFrame) {
		*err = fmt.Errorf("%s: %w", name, *err)
		return
	}
	*err = fmt.Errorf("%w: invalid %s: %w", message.ErrFrame, name, *err)
}
