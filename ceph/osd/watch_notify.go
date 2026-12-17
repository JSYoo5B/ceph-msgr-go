package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h, osdc/Objecter.h, messages/MWatchNotify.h and osd/Watch.cc.
// Upstream sources are LGPL-2.1; no implementation is copied.

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// Watch operations of CEPH_OSD_OP_WATCH (CEPH_OSD_WATCH_OP_*) and MWatchNotify
// event opcodes (CEPH_WATCH_EVENT_*).
const (
	// WatchUnwatch removes a watch.
	WatchUnwatch uint8 = 0
	// WatchRegister registers a watch.
	WatchRegister uint8 = 3
	// WatchReconnect reestablishes a watch.
	WatchReconnect uint8 = 5
	// WatchPing keeps a watch alive.
	WatchPing uint8 = 7
	// WatchEventNotify delivers a notification to a watcher.
	WatchEventNotify uint8 = 1
	// WatchEventComplete reports notification completion.
	WatchEventComplete uint8 = 2
	// WatchEventDisconnect reports loss of the watch.
	WatchEventDisconnect uint8 = 3
)

// WatchInput is the active input for WATCH, NOTIFY and NOTIFY_ACK.
// Operation.Data is the user notification or acknowledgement blob. NOTIFY
// uses ProtocolVersion 1; WATCH uses Action, Generation and TimeoutSeconds.
// Direct Request submission is rejected: WatchObject and NotifyObject reserve
// a unique cookie and event consumer before transmitting these operations.
type WatchInput struct {
	Cookie, Version, NotifyID                   uint64
	Generation, TimeoutSeconds, ProtocolVersion uint32
	Action                                      uint8
}

// NotifyIdentity names one watcher of a notify: its global ID and its
// watch cookie.
type NotifyIdentity struct{ GlobalID, Cookie uint64 }

// NotifyReply is one watcher's acknowledgement of a notify and the reply
// bytes it sent.
type NotifyReply struct {
	NotifyIdentity
	Data []byte
}

// Watcher preserves one watch_item_t in server order. NameType/NameNumber
// are the wire entity_name_t, not the identity of this observing client.
// TimeoutSeconds is the registered timeout, not remaining watch lifetime.
type Watcher struct {
	NameType       uint8
	NameNumber     int64
	Cookie         uint64
	TimeoutSeconds uint32
	Address        ceph.Address
}

// WatchNotifyEvent is an MWatchNotify 3/1 an OSD sends
// (messages/MWatchNotify.h, osd/Watch.cc): Opcode WatchEventNotify with
// the notifier's payload, WatchEventComplete with the result, the
// replies (ascending by global ID, then cookie) and the missed watchers,
// or WatchEventDisconnect. Version is the object version and
// NotifierGlobalID the notifier's global ID, both as a stock OSD passes
// them.
type WatchNotifyEvent struct {
	Opcode           uint8
	Cookie           uint64
	Version          uint64
	NotifyID         uint64
	Payload          []byte
	ReturnCode       int32
	NotifierGlobalID uint64
	Replies          []NotifyReply
	Missed           []NotifyIdentity
}
