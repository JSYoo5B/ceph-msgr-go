// Package presence is one daemon identity's presence on the cluster
// messenger, the role-neutral core the daemon roles (daemon/mon,
// daemon/mgr, daemon/osd and daemon/mds) build on: the CephX principal with
// its global ID, tickets and rotating service secrets, the MON session that
// renews and refreshes them and reconnects, and the acceptors and dialed
// sessions registered with the daemon so that its Close and failure end
// them. A role plugs into a Daemon through Role; this package decides no
// role's behavior.
//
// The package also declares what more than one role shares: the listener
// of MGR-protocol sessions (Listener, Peer and CommandListener), the MgrMap
// and address types, and the message types one role sends and another
// receives. A role's own messages, options and errors stay in its package.
//
// The consumer supplies each role's decisions and data; the daemon packages
// provide wire encoding, identity, authentication, sessions and bounded
// delivery. A daemon command that fails after its transmission started
// returns a messenger.OutcomeUnknownError: the daemon may have executed it,
// and no role sends it again on its own. The types the daemon roles share
// with the CLIENT side, such as mds.Caps, mds.Lease, mds.MapUpdate and
// osd.Reply, are those of packages client/mds and client/osd, and the errors
// of the control API and of the CLIENT connections are packages
// client/control's, client/osd's and client/mds's: a daemon package defines
// only the errors of what it implements and does not redeclare, alias or
// forward any other name. See README.md for the current verification
// status.
package presence
