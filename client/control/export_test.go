package control

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// WatchView is the registration state of a MON watch stream. The native
// tests of this module that follow a watch across MON changes read it through
// WatchOf; the stream's package keeps the state itself unexported.
type WatchView struct {
	// Core is the core of the client that opened the stream.
	Core *client.Core
	// The fields below are read under Core.Mu: the caller holds it while it
	// calls WatchOf.
	Source   *messenger.Session // admitted MON the watch is registered on
	Observed *messenger.Session // last registered MON, kept for attribution
	Terminal error
	Pending  bool // an item is held for the next read
	SlotHeld bool // the client still names this stream as its watch of the kind
}

// WatchOf reads service-map state with the caller holding Core.Mu.
func WatchOf(s *ServiceMapStream) WatchView {
	w := &s.watch
	return WatchView{Core: w.client.core, Source: w.source, Observed: w.observed, Terminal: w.terminal,
		Pending: s.pending != nil, SlotHeld: w.client.monWatches().serviceMap == s}
}
