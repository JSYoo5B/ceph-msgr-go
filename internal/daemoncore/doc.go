// Package daemoncore is the engine of the daemon roles (packages daemon/mgr,
// daemon/osd and daemon/mds): one daemon identity's MON control channel and
// the registry of the acceptors and sessions its role opens. Package
// daemon/presence declares the types the role APIs expose; this package
// keeps the engine, its CephX state and the lock protocol between the
// engine and the roles out of the public API.
package daemoncore
