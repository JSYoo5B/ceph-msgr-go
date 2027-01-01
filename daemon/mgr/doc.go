// Package mgr provides the MON control channel, active MGR connector and acceptor for stock
// MON, MDS, standby MGR, OSD and CLIENT sessions of a manager daemon.
//
// The role targets Tentacle (20) and Umbrella (21). The client packages
// start at Quincy (17). A MON minimum of 20 alone cannot establish the
// release of each peer during an upgrade.
//
// # Umbrella v21.2.2
//
// The MON channel adds SERVER_UMBRELLA (52 with 57) for opaque OSDMaps
// per src/osd/OSDMap.h. Report headers retain the Tentacle layout. The
// MPGStats decoder accepts pg_stat_t 31/22 and reports the version and
// the v30 fields. It skips the appended last_degraded field.
//
// Dial opens the MON control channel of a Daemon. MonitorSession binds
// beacons, reports, commands, version queries and subscriptions to one MON
// session. Drain Next in arrival order. Dial maintains monmap and mgrmap.
// Subscribe again for other items, including mgrdigest, after reconnect.
// Consumers apply maps and KV updates and match command replies by TID.
// Daemon.DialManager opens a separate session for standby reporting.
// Daemon.Listen serves incoming connections
// through presence.Listener in daemon/presence. On IPv6 with CRC and
// aes, TestCephMgrPeerResetIntegration observes a stock OSD receive a
// full reset and identify again after a fixture-induced stateful session.
// Stock MON selects the active daemon, publishes the map and issues
// keys; the consumer decides availability, beacon and report contents, which
// authenticated peer it admits and what an active or standby daemon does.
// The library runs no modules, aggregates no statistics and decides no
// configuration.
//
// Daemon.OpenOSD uses the unbound default client policy and mgr.<global ID>.
// In Tentacle v20.2.4, mgr/MgrStandby.cc sets Objecter incarnation zero.
// The objecter calls in mgr/BaseMgrModule.cc wait for maps or send OSD and
// PG commands. MCommand carries a daemon-wide TID and no incarnation.
// This path issues no MOSDOp and handles no MOSDBackoff. Unsolicited
// messages are discarded. Consumers obtain maps through MON, choose
// targets and decide when to reopen a lost session.
package mgr
