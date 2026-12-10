package daemon

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// Presence is the part of package daemon/presence that its role packages
// and their tests reach without it being exported, so that CephX types
// stay out of that package's API: the constructor taking a CephX principal
// and the CephX state a role builds authorizers and verifiers from. D is
// the daemon type, O its options and R its role interface.
type Presence[D, O, R any] struct {
	// New prepares the daemon of a principal for role.
	New func(ctx context.Context, options O, auth *cephx.Client, role R) (*D, error)
	// Ticket returns a copy of the held authentication state.
	Ticket func(d *D) *cephx.Client
	// RotatingKey returns the held rotating secret of exactly id;
	// RotatingKeyLocked is RotatingKey with the daemon's lock held.
	RotatingKey, RotatingKeyLocked func(d *D, id uint64) (cephx.Key, bool)
}

// presence holds the Presence SetPresence installed.
var presence any

// SetPresence installs p. Package daemon/presence installs it from its
// package initialization, before any other package can hold a daemon; it
// is not for concurrent use.
func SetPresence[D, O, R any](p Presence[D, O, R]) { presence = p }

// PresenceOf returns the installed Presence for packages of this module.
// Being internal, it is unreachable from other modules. It panics when no
// Presence for D, O and R is installed.
func PresenceOf[D, O, R any]() Presence[D, O, R] {
	p, ok := presence.(Presence[D, O, R])
	if !ok {
		panic("daemon: no presence accessor for these types")
	}
	return p
}
