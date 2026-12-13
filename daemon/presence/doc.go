// Package presence declares what the daemon roles (daemon/mgr, daemon/osd
// and daemon/mds) expose of one daemon identity's presence on the cluster
// messenger: the admitted Identity, the local State with its Tickets and
// RotatingKeys, and the causes that end a daemon (ErrIdentityChanged,
// TerminalError). The role-neutral core those roles build on, which
// authenticates the CephX principal, keeps its global ID, tickets and
// rotating service secrets, renews and refreshes them on the MON session it
// reconnects, and ends the acceptors and dialed sessions registered with
// the daemon on its Close and failure, is internal to this module and
// decides no role's behavior.
//
// The package also declares what more than one role shares: the listener
// of MGR-protocol sessions (Listener, Peer and CommandListener), the
// ManagerMap projection of a MgrMap, and the message types one role sends
// and another receives. Addresses, MgrMap standbys and beacon clients use
// the ceph and ceph/maps types. A role's own messages, options and errors
// stay in its package.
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
