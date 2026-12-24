// Package daemoncore provides the MON control channel and session registry
// for daemon/mgr, daemon/osd and daemon/mds. Package daemon/mon manages
// its own endpoint and uses the shared bounds, admission loop, link state
// and manager report handling.
//
// Package
// daemon/presence declares the types the role APIs expose; this package
// keeps the engine, its CephX state and the lock protocol between the
// engine and the roles out of the public API.
package daemoncore
