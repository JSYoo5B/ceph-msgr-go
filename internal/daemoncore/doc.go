// Package daemoncore provides the MON control channel and session registry
// for daemon/mgr, daemon/osd and daemon/mds. Package daemon/mon manages
// its own endpoint and uses the shared bounds, admission loop, link state
// and manager report handling.
//
// Daemon authenticates one principal, maintains its global ID, renews
// tickets and rotating service secrets and reconnects to MON. Close and
// terminal failures end the registered listeners and dialed sessions.
// Each role supplies its subscriptions and delivery rules. The public
// types shared by these roles live in daemon/presence.
//
// See Ceph v20.2.6 src/mon/MonClient.cc and the setup in src/mgr/MgrStandby.cc,
// src/osd/OSD.cc and src/mds/MDSDaemon.cc.
package daemoncore
