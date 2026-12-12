package presence

import (
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// The identity, state and terminal causes of the daemon-role core (protocol
// stage 3, SPEC.md "Protocol stages") as the role APIs report them. The
// core itself, one daemon identity's MON control channel and the registry
// of its acceptors and sessions, is internal to this module.

// ErrIdentityChanged ends a Daemon whose MON session would carry a
// different global ID than the one it was admitted with: a MON assigned a
// new ID on reconnection or in a renewal reply. The consumer starts a new
// lifecycle; work fenced by the old global ID stays fenced.
var ErrIdentityChanged = errors.New("ceph: MGR daemon global ID changed")

// TerminalError marks a MON session cause that ends the daemon because
// every other MON session would meet it again: a MonMap of another cluster,
// or a committed MonMap or MgrMap this library cannot decode. A role's
// delivery returns one for a cause that ends the daemon.
type TerminalError struct{ Err error }

func (e *TerminalError) Error() string { return e.Err.Error() }

func (e *TerminalError) Unwrap() error { return e.Err }

// Identity is the identity a daemon was admitted with. The global ID
// is the MON's assignment, separate from the configured name, and fixed for
// the daemon's lifetime.
type Identity struct {
	Entity   string    // The principal, <type>.<id>.
	Name     string    // The bare <id>.
	GlobalID uint64    // MON-assigned.
	FSID     ceph.FSID // From the authenticated MonMap.
}

// RotatingKey identifies one rotating service secret without its key
// material.
type RotatingKey struct {
	ID      uint64
	Expires time.Time
}

// RotatingKeys describes the held rotating service secrets of the daemon's
// own service. Keys are in ascending ID order (native previous, current,
// next). Generation counts complete sets published locally (zero: none
// yet); Invalidations counts auth-epoch invalidations, which discard the
// held set. MonitorGeneration is the MON session whose reply the set came
// from.
type RotatingKeys struct {
	Keys              []RotatingKey
	MaxVersion        uint64
	Generation        uint64
	Invalidations     uint64
	MonitorGeneration uint64
	Received          time.Time
}

// Ticket is the local schedule and numeric secret ID of one held
// service ticket, without key or ticket material. Service is "auth",
// "mon", "osd", "mds" or "mgr".
type Ticket struct {
	Service             string
	SecretID            uint64
	Expires, RenewAfter time.Time
}

// State is a local point-in-time view. It performs no I/O and holds
// no secrets.
type State struct {
	Closed   bool
	Err      error // Terminal cause, once the daemon has failed or closed.
	Identity Identity
	Monitor  struct {
		Ready      bool
		Endpoint   string // Peer of the held MON connection.
		Generation uint64 // Local count of admitted MON sessions.
		MapEpoch   uint32
		AuthEpoch  uint32
	}
	Tickets  []Ticket
	Renewals uint64 // Accepted in-session ticket renewals.
	// RotatingKeys are the held rotating secrets of the daemon's service.
	RotatingKeys RotatingKeys
	// StaleRotatingReplies counts verified rotating-secret replies that were
	// not published because their request predates the current MON
	// session, auth epoch or invalidation.
	StaleRotatingReplies uint64
}
