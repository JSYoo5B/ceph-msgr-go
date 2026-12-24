package mon

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// MonAuth is a received MAuth 1/1: the CephX protocol and the auth payload
// (answered with daemon/mon Peer.CephX in this repository's API), and the MonMap
// epoch the client holds. Payload aliases the received message.
type MonAuth struct {
	PaxosVersion uint64
	Protocol     uint32
	Payload      []byte
	MonMapEpoch  uint32
}

// MonAuthReply is MAuthReply 1/1. Result is the wire error code.
type MonAuthReply struct {
	Protocol uint32
	Result   int32
	GlobalID uint64
	Payload  []byte
	Message  string
}

// MonGetOSDMap is a received MMonGetOSDMap 1/1: inclusive full and
// incremental epoch ranges (zero for none).
type MonGetOSDMap struct {
	PaxosVersion                      uint64
	FullFirst, FullLast               uint32
	IncrementalFirst, IncrementalLast uint32
}

// MonSubscription is one MMonSubscribe entry: the topic, the requested
// start (0 for the latest full map, otherwise the next epoch wanted) and
// the raw flags (CEPH_SUBSCRIBE_ONETIME is 1).
type MonSubscription struct {
	Topic string
	Start uint64
	Flags uint8
}

// MonSubscribe is a received MMonSubscribe 3/1 (SUBSCRIBE2, which every
// session of this role negotiates): entries in ascending topic order and
// the sender's hostname. A stock MON adds or replaces only the named
// topics; an omitted topic is not an unsubscription.
type MonSubscribe struct {
	Entries  []MonSubscription
	Hostname string
}

// MonSubscribeAck is MMonSubscribeAck 1/1: the renewal interval in seconds
// and the FSID. It names no topic: it neither accepts nor refuses one.
type MonSubscribeAck struct {
	Interval uint32
	FSID     ceph.FSID
}

// MonCommandRequest is a received MMonCommand 1/1: the FSID, the command
// strings and the input. Input aliases the received message's Data slice.
type MonCommandRequest struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	Command      []string
	Input        []byte
}

// MonCommandAck is MMonCommandAck 1/1: the result code and status string,
// the command echoed, and the output in the data segment. PaxosVersion is
// the version the MON reports with its answer.
type MonCommandAck struct {
	PaxosVersion uint64
	Result       int32
	Status       string
	Command      []string
	Output       []byte
}

// MonStatfs is a received MStatfs 2/1: the FSID and an optional data pool.
type MonStatfs struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	DataPool     *int64
}

// MonPoolOp is a received MPoolOp 4/2. The obsolete auid is ignored, as the
// pinned decoder ignores it, and the v4 padding byte skipped.
type MonPoolOp struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	Pool, Op     uint32
	SnapID       uint64
	Name         string
	CrushRule    int16
}

// MonPoolOpReply is MPoolOpReply 1/1: the signed result code, the OSDMap epoch
// and optional response data (written only when nonempty, as the pinned
// encoder does).
type MonPoolOpReply struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	Code         int32
	Epoch        uint32
	Response     []byte
}

// MonGetPoolStats is a received MGetPoolStats 1/1.
type MonGetPoolStats struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	Pools        []string
}

// MonGetPoolStatsReply is MGetPoolStatsReply 2/1. PoolStats is the
// consumer's complete encoding of the pool name to pool_stat_t map (u32
// count, then each name and pool_stat_t structure, names ascending),
// encoded for the session's features as the pinned encoder encodes it.
type MonGetPoolStatsReply struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	PoolStats    []byte
	PerPool      bool
}

// MonGetConfig is a received MGetConfig 1/1: the entity, host and device
// class the sender asks configuration for.
type MonGetConfig struct {
	Entity      ceph.EntityName
	Host        string
	DeviceClass string
}

// MonGetVersionRequest is a received MMonGetVersion 1/1.
type MonGetVersionRequest struct {
	Handle uint64
	What   string
}

// MonMDSMap is MMDSMap 2/1: the FSID, the epoch, the consumer's MDSMap
// encoding and the file system name. The pinned encoder re-encodes the map
// for a session without PGID64, MDSENC, MSG_ADDR2 or SERVER_NAUTILUS;
// such a session is refused with ErrMonMessageFeature.
type MonMDSMap struct {
	FSID   ceph.FSID
	Epoch  uint32
	Map    []byte
	FSName string
}

// NVMeofGwBeacon is a received MNVMeofGwBeacon. It is delivered raw: its
// gateway subsystem and availability state are mon/NVMeofGwTypes.h
// structures without a versioned envelope, whose layout the beacon's own
// header version (1 or 2, chosen by the gateway's constructor argument, not
// by session features) selects; the library decodes only the Paxos prefix
// and the gateway identity strings and keeps the rest as Body.
// Body aliases the received message.
type NVMeofGwBeacon struct {
	Version                uint16
	PaxosVersion           uint64
	GatewayID, Pool, Group string
	Body                   []byte
}

// MonLoadTargets is a received MMDSLoadTargets 1/1: the sender's GID and
// its export targets, ranks ascending.
type MonLoadTargets struct {
	PaxosVersion uint64
	GlobalID     uint64
	Targets      []int32
}
