package codec

import (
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
