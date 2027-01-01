package osd

import (
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// OSDPing ops (MOSDPing.h). A stock OSD sends PING, PING_REPLY and YOU_DIED;
// the others have no pinned sender or handler and are carried as received.
const (
	// OSDPingHeartbeat carries a heartbeat.
	OSDPingHeartbeat uint8 = 0
	// OSDPingStartHeartbeat requests heartbeat monitoring.
	OSDPingStartHeartbeat uint8 = 1
	// OSDPingYouDied tells a peer it was marked down.
	OSDPingYouDied uint8 = 2
	// OSDPingStopHeartbeat requests an end to heartbeat monitoring.
	OSDPingStopHeartbeat uint8 = 3
	// OSDPingPing requests a heartbeat reply.
	OSDPingPing uint8 = 4
	// OSDPingReply answers a heartbeat ping.
	OSDPingReply uint8 = 5
)

// Span is a ceph::signedspan as encoded (include/encoding.h duration
// encoding): whole seconds and the nanosecond remainder, each an int32 with
// the sign of the span. It is kept as received.
type Span struct{ Seconds, Nanoseconds int32 }

// Duration is the span the encoding names.
func (s Span) Duration() time.Duration {
	return time.Duration(s.Seconds)*time.Second + time.Duration(s.Nanoseconds)
}

// OSDPing is MOSDPing version 5. Padding is the number of zero bytes after
// the version-5 fields (the encoded padding length). DeltaUB is nil when
// absent.
type OSDPing struct {
	FSID                         ceph.FSID
	MapEpoch                     uint32
	Op                           uint8
	PingStamp                    ceph.UTime
	UpFrom                       uint32
	MonoPingStamp, MonoSendStamp Span
	DeltaUB                      *Span
	Padding                      uint32
}
