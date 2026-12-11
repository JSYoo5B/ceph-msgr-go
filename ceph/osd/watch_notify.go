package osd

// Independently translated from Ceph 20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h, osdc/Objecter.h, messages/MWatchNotify.h and osd/Watch.cc.
// Upstream sources are LGPL-2.1; no implementation is copied.

// Watch operations of CEPH_OSD_OP_WATCH (CEPH_OSD_WATCH_OP_*) and MWatchNotify
// event opcodes (CEPH_WATCH_EVENT_*).
const (
	WatchUnwatch         uint8 = 0
	WatchRegister        uint8 = 3
	WatchReconnect       uint8 = 5
	WatchPing            uint8 = 7
	WatchEventNotify     uint8 = 1
	WatchEventComplete   uint8 = 2
	WatchEventDisconnect uint8 = 3
)
