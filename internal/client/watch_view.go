package client

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// WatchView is the registration state of a MON watch stream. The native
// tests of this module that follow a watch across MON changes read it through
// WatchOf; the stream's package keeps the state itself unexported.
type WatchView struct {
	// Core is the core of the client that opened the stream.
	Core *Core
	// The fields below are read under Core.Mu: the caller holds it while it
	// calls WatchOf.
	Source   *messenger.Session // admitted MON the watch is registered on
	Observed *messenger.Session // last registered MON, kept for attribution
	Terminal error
	Pending  bool // an item is held for the next read
	SlotHeld bool // the client still names this stream as its watch of the kind
}

// watchAccessor holds a func(*S) WatchView for the stream type S that
// SetWatchAccessor installed.
var watchAccessor any

// SetWatchAccessor installs the function that describes a stream of type *S.
// The package that defines the stream installs it from its package
// initialization; it is not for concurrent use.
func SetWatchAccessor[S any](view func(*S) WatchView) {
	watchAccessor = view
}

// WatchOf describes stream for packages of this module. It panics when no
// accessor for *S is installed.
func WatchOf[S any](stream *S) WatchView {
	view, ok := watchAccessor.(func(*S) WatchView)
	if !ok {
		panic("client: no watch accessor for this stream type")
	}
	return view(stream)
}
