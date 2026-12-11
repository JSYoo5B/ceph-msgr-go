package presence

import (
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Daemon message types shared by roles: what the OSD and MDS roles send a
// MON and the MON role receives or pushes (internal/proto/osd and
// internal/proto/mds state each field and refusal).
type (
	MDSBeacon      = mdsproto.Beacon
	MDSRemoveSnaps = mdsproto.RemoveSnaps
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
