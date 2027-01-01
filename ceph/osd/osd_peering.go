package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ErrOSDPeerVersion reports an OSD peering, replication or scrub message whose
// header version and compat are not the ones the pinned Tentacle encoder
// writes, including versions inside the message's compat range.
var ErrOSDPeerVersion = errors.New("ceph messenger: OSD peer message version not admitted")

// ErrOSDPeerContent reports consumer-supplied OSD peering, replication or scrub
// content that cannot be encoded as the pinned encoder would: a malformed raw
// structure, a structure version the pinned encoder does not write, or a
// message over the limit.
var ErrOSDPeerContent = errors.New("ceph messenger: invalid OSD peer message content")

// BlkinTrace is the blkin_trace_info a Messenger message carries
// (Message::encode_trace in msg/Message.cc): trace, span and parent span
// IDs. A message without a trace carries zeros, which is the zero value.
type BlkinTrace struct {
	TraceID, SpanID, ParentSpanID uint64
}

// OSDReqID is an osd_reqid_t (structure 2/2): the requesting entity name
// (type and number), its TID and its incarnation.
type OSDReqID struct {
	NameType uint8
	NameNum  int64
	TID      uint64
	Inc      int32
}

// HObject is an hobject_t (structure 4/3, common/hobject.cc): locator key,
// object name, snapshot, hash, the max marker, namespace and pool.
// For the minimum object, set Pool to math.MinInt64 and leave all other
// fields zero. A zero HObject has pool 0 (Ceph v20.2.4 src/common/hobject.h).
type HObject struct {
	Key, Name string
	Snap      uint64
	Hash      uint32
	Max       bool
	Namespace string
	Pool      int64
}

// PGLease is a pg_lease_t (structure 1/1): readable_until, readable_until_ub
// and interval, each a ceph::signedspan.
type PGLease struct {
	ReadableUntil, ReadableUntilUB, Interval Span
}

// PGLeaseAck is a pg_lease_ack_t (structure 1/1).
type PGLeaseAck struct {
	ReadableUntilUB Span
}

// PGNotify is a pg_notify_t (structure 4/2): the query and send epochs, the
// target and sender shards and the sender's PG feature claim
// (pg_feature_vec_t), carried unchanged. Info is a complete pg_info_t and
// PastIntervals a complete PastIntervals structure.
type PGNotify struct {
	QueryEpoch, EpochSent uint32
	Info                  []byte
	To, From              int8
	PastIntervals         []byte
	PGFeatures            uint64
}

// Query types of pg_query_t (osd/osd_types.h).
const (
	// PGQueryInfo requests information from a placement group peer.
	PGQueryInfo int32 = 0
	// PGQueryLog requests a log from a placement group peer.
	PGQueryLog int32 = 1
	// PGQueryMissing requests missing object information from a placement group peer.
	PGQueryMissing int32 = 4
	// PGQueryFullLog requests the full log from a placement group peer.
	PGQueryFullLog int32 = 5
)

// PGQuery is a pg_query_t (structure 3/3). Since is meaningful for a LOG
// query. History is a complete pg_history_t structure.
type PGQuery struct {
	Type      int32
	Since     ceph.EVersion
	History   []byte
	EpochSent uint32
	To, From  int8
}

// OSDPGNotify2 is MOSDPGNotify2 1/1, sent at CEPH_MSG_PRIO_HIGH by its
// constructor. Its map epoch is Notify.EpochSent and its minimum epoch
// Notify.QueryEpoch (MOSDPGNotify2::get_map_epoch, get_min_epoch).
type OSDPGNotify2 struct {
	PG     SPGID
	Notify PGNotify
}

// OSDPGQuery2 is MOSDPGQuery2 1/1, sent at CEPH_MSG_PRIO_HIGH by its
// constructor; its map and minimum epochs are Query.EpochSent.
type OSDPGQuery2 struct {
	PG    SPGID
	Query PGQuery
}

// OSDPGInfo2 is MOSDPGInfo2 1/1, sent at CEPH_MSG_PRIO_HIGH by its
// constructor. Info is a complete pg_info_t structure; Lease and LeaseAck are
// nil when absent.
type OSDPGInfo2 struct {
	PG                  SPGID
	EpochSent, MinEpoch uint32
	Info                []byte
	Lease               *PGLease
	LeaseAck            *PGLeaseAck
}

// OSDPGLog is MOSDPGLog 6/6, sent at CEPH_MSG_PRIO_HIGH by its constructor.
// Info (pg_info_t), Log (pg_log_t), Missing (pg_missing_t) and PastIntervals
// are complete raw structures. Missing is encoded for the session's features:
// its pg_missing_item entries select their form by SERVER_OCTOPUS
// (osd/osd_types.h pg_missing_item::encode), and the pinned encoder asserts
// SERVER_NAUTILUS of the session. The PG is the pg_t inside Info with the
// shard To (MOSDPGLog::get_spg); daemon/osd.PGLogSPG reads it.
// Lease is nil when absent.
type OSDPGLog struct {
	Epoch, QueryEpoch  uint32
	Info, Log, Missing []byte
	PastIntervals      []byte
	To, From           int8
	Lease              *PGLease
}

// OSDPGTrim is MOSDPGTrim 2/2: trim the PG's log to TrimTo.
type OSDPGTrim struct {
	Epoch  uint32
	PG     SPGID
	TrimTo ceph.EVersion
}

// OSDPGLease is MOSDPGLease 1/1.
type OSDPGLease struct {
	Epoch uint32
	PG    SPGID
	Lease PGLease
}

// OSDPGLeaseAck is MOSDPGLeaseAck 1/1.
type OSDPGLeaseAck struct {
	Epoch    uint32
	PG       SPGID
	LeaseAck PGLeaseAck
}

// OSDPGRemove is MOSDPGRemove 3/3. PGs is a vector: order and repetition are
// the sender's.
type OSDPGRemove struct {
	Epoch uint32
	PGs   []SPGID
}
