package main

// capMONPause admits the paused-MON cell (TestCephPausedMonitorIntegration)
// on the ordinary three-MON/two-MGR fixture with 120 s AUTH tickets. That cell
// pauses the MON its client is connected to until the other two form a later
// election, about 20 to 25 s. A stock MGR on the paused MON notices only after
// mon_client_ping_timeout (30 s), so it is still on that MON when the pause
// ends and then reclaims its global_id with an AUTH ticket from before the
// pause. Under the fixture's ordinary 12 s AUTH tickets the MON keeps the
// rotating AUTH secret behind that ticket for only 12 to 24 s (KEY_ROTATE_NUM
// in ceph/ceph/blob/v20.2.4/src/auth/Auth.h, KeyServer::_rotate_secret in
// src/auth/cephx/CephxKeyServer.cc) and refuses the reclaim with -EACCES
// (CephxServiceHandler::verify_old_ticket in
// src/auth/cephx/CephxServiceHandler.cc). The MGR's MonClient then stops for
// good once its last pending connection fails (MonClient::_finish_hunting in
// src/mon/MonClient.cc): it refreshes no rotating key and sends no report or
// beacon again, refuses every later authorizer with -13, and the MON marks it
// down, so every later cell that needs that MGR failed. The cell runs alone on
// its own fixture with this capability, so the ordinary rows keep their 12 s
// AUTH tickets for the renewal cells.
var capMONPause = defineCapability("mon-pause",
	"admit the paused-MON cell alone on the three-MON/two-MGR fixture, with 120 s AUTH tickets",
	"OSD=0 MGR_COUNT=2", nil)
