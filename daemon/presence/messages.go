package presence

import (
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrStaleGeneration refuses a send for a session generation that is no
// longer current; it is wrapped with messenger.ErrNotSent.
var ErrStaleGeneration = messenger.ErrStaleGeneration

// OutboundMessage is one message to send on a daemon session (the raw
// form every role accepts); the library assigns its sequence.
type OutboundMessage struct {
	Transaction                            uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte
}
