// Package daemon holds what the daemon packages (daemon/presence,
// internal/daemoncore, daemon/mon, daemon/mgr, daemon/osd and daemon/mds)
// share without making it part of their API: the bounded inbound queue of
// a daemon-role session, the send and reply outcome helpers and the roles'
// test seams.
package daemon
