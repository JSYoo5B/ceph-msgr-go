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
package presence
