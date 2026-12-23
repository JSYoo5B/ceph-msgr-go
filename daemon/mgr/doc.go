// Package mgr provides the MON control channel, active MGR connector and acceptor for stock
// MON, MDS, standby MGR, OSD and CLIENT sessions of a manager daemon.
//
// Dial opens the MON control channel of a Daemon. MonitorSession binds
// beacons, reports, commands, version queries and subscriptions to one MON
// session. Drain Next in arrival order. Dial maintains monmap and mgrmap.
// Subscribe again for other items, including mgrdigest, after reconnect.
// Consumers apply maps and KV updates and match command replies by TID.
// Daemon.DialManager opens a separate session for standby reporting.
// Daemon.Listen serves incoming connections
// through presence.Listener in daemon/presence.
// Stock MON selects the active daemon, publishes the map and issues
// keys; the consumer decides availability, beacon and report contents, which
// authenticated peer it admits and what an active or standby daemon does.
// The library runs no modules, aggregates no statistics and decides no
// configuration.
package mgr
