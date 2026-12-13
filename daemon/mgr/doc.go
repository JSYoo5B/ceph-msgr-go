// Package mgr is the MGR daemon role (protocol stage 3, SPEC.md "Protocol
// stages"): the MON control channel of a manager implementation above this
// library (Dial and Daemon, daemon.go) with its session-bound reports to MON
// (MonitorSession, report.go), and the acceptor for stock OSD and CLIENT
// sessions as that MGR (Daemon.Listen over presence.Listener, whose types
// are in package daemon/presence). The contract of each item is in its doc
// comment. Stock MON selects the active daemon, publishes the map and issues
// keys; the consumer decides availability, beacon and report contents, which
// authenticated peer it admits and what an active or standby daemon does.
// The library runs no modules, aggregates no statistics and decides no
// configuration.
package mgr
