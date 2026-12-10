// Package client holds the client core of a control.Client: the MON session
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
// The package imports neither client/control nor a daemon package. The public
// vocabulary it works with (Key, Command, Result and CommandError in package
// ceph; ConnectionMode, OutcomeUnknownError, ErrClosed and ErrLimitExceeded in
// package messenger) is imported from those packages, and the owner passes
// the sentinels of its own API that the core must return, such as
// control.ErrManagerChanged, in Config.
//
// Packages of this module obtain the core of a *control.Client through Of and
// its resolved options through OptionsOf; package control installs the
// accessor, which, being internal, is unreachable from other modules.
// WatchOf describes the registration of a MON watch stream for the native
// tests that follow one across MON changes.
//
// Mu guards the core's mutable state and the state registered kinds keep
// beside it, so one critical section can check the MON session, the
// authenticated identity and a child connection together. The fields that Mu
// guards are exported for packages of this module that hold the lock; their
// comments state the invariants a writer keeps.
package client
