package cephmsgr

import (
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Daemon message types shared by roles: what the OSD and MDS roles send a
// MON and the MON role receives or pushes (internal/proto/osd and
// internal/proto/mds state each field and refusal).
type (
	MDSBeacon              = mdsproto.Beacon
	MDSRemoveSnaps         = mdsproto.RemoveSnaps
	OSDMarkMeDown          = osdproto.OSDMarkMeDown
	MonGetPurgedSnapsReply = osdproto.MonGetPurgedSnapsReply
	OSDPGCreate2           = osdproto.OSDPGCreate2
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

// SubscribeItem is one MMonSubscribe entry of a daemon role's
// Subscribe: the map name, the first epoch wanted (0: the latest) and the
// flags (1: one time).
type SubscribeItem = mon.SubscribeItem
