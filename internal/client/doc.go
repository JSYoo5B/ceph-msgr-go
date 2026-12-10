// Package client holds the client core of a cephmsgr.Client: the MON session
// admitted by Dial and kept current across MON failover and ticket renewal,
// the CephX state and authentication epochs, the MonMap and MgrMap, the active
// MGR session opened on demand, the reconnect and renewal supervisor, and the
// opening and attachment of every session the client owns.
//
// The core knows no lower connection kind. Code that keeps state beside it
// (MON watches, and OSD, MDS and MGR service connections) registers that state
// as a Kind: the first Kind.Of call on a core creates the state and registers
// its Hooks, through which the core dispatches MON subscription messages and
// reports MON session failure and replacement, authentication rejection,
// identity changes and Close. Child connections are kept in a Registry inside
// their kind's state, derive their context from Core.Ctx and attach their
// sessions with Attach, so Close reaches them without the core naming them.
//
// The package does not import cephmsgr. The public vocabulary (Key,
// ConnectionMode, Command, Result, CommandError, OutcomeUnknownError,
// ErrClosed, ErrLimitExceeded and the other exported errors) has its one home
// in cephmsgr; see the cephmsgr package documentation. The core works with
// the internal values those names denote: it returns session.ErrClosed, the
// value of messenger.ErrClosed, and the owner passes the public sentinels it
// must return, such as cephmsgr.ErrManagerChanged, in Config.
//
// Packages of this module obtain the core of a *cephmsgr.Client through Of;
// the accessor is installed by cephmsgr and, being internal, unreachable from
// other modules.
//
// Mu guards the core's mutable state and the state registered kinds keep
// beside it, so one critical section can check the MON session, the
// authenticated identity and a child connection together. The fields that Mu
// guards are exported for packages of this module that hold the lock; their
// comments state the invariants a writer keeps.
package client
