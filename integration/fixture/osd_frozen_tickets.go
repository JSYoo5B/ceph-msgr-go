package main

// capOSDFrozenTickets gives one test of the four- or six-OSD BlueStore
// erasure-capacity topology that holds an OSD paused for up to 16 s (the
// held final transaction of the COPY_FROM loss tests) a 120 s AUTH ticket
// validity (provider.go fixtureTicketTTLs). Service tickets keep the
// ordinary 12 s.
//
// The ordinary 12 s AUTH ticket is too short for such a pause. In the pinned
// source (Ceph v20.2.4):
//
//   - The MON encrypts an AUTH ticket with the "current" of three rotating
//     AUTH secrets (KeyServerData::get_service_secret,
//     src/auth/cephx/CephxKeyServer.cc:95-135) and replaces the oldest of
//     them once the current one expires, one auth_mon_ticket_ttl apart
//     (KeyServer::_rotate_secret, CephxKeyServer.cc:285-331, and
//     RotatingSecrets::add, src/auth/Auth.h:196-216). A ticket stays decodable only while its
//     secret is one of the three: as little as one validity, 12 s, after it
//     was issued.
//   - A native MonClient renews its AUTH ticket at three quarters of its
//     validity (src/auth/cephx/CephxProtocol.cc:218-223), on its one-second
//     tick, and presents the old ticket in the renewal
//     (CephxClientHandler::build_request,
//     src/auth/cephx/CephxClientHandler.cc:57-104). So a paused OSD resumes with a
//     ticket up to about 9 s old plus the pause.
//   - The MON refuses a ticket whose secret it no longer holds with -EACCES
//     (CephxServiceHandler::verify_old_ticket,
//     src/auth/cephx/CephxServiceHandler.cc:73-150) and closes that session
//     (AuthMonitor::prep_auth, src/mon/AuthMonitor.cc:973-978). The
//     MonClient then hunts, and every new session presents the same ticket
//     to reclaim the same global_id (CephxClientHandler::reset,
//     CephxClientHandler.cc:50-55, keeps it), so each one is
//     refused too: "handle_auth_bad_method failed to auth with my available
//     methods: (13) Permission denied", for the life of the daemon.
//
// A 120 s AUTH ticket stays decodable for at least 120 s after it was
// issued, and the paused OSD presents one at most about 90 s plus the pause
// old.
var capOSDFrozenTickets = defineCapability("osd-frozen-tickets",
	"give one test that pauses an OSD of the four- or six-OSD BlueStore erasure-capacity topology for up to 16 s a 120 s AUTH ticket",
	"OSD=1 OSD_STORE=bluestore SHORT_TICKETS=0", func(p profile) bool { return p.osdTopology().erasureCapacity != "" })
