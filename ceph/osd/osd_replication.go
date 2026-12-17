package osd

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// Acknowledgement flags of MOSDRepOp.acks_wanted and MOSDRepOpReply.ack_type
// (include/rados.h). A stock primary asks for ACK and ONDISK
// (ReplicatedBackend::generate_subop) and advances its commit wait only on a
// reply with ONDISK (ReplicatedBackend::do_repop_reply), which a stock
// replica sends from its ObjectStore commit callback
// (ReplicatedBackend::repop_commit).
const (
	// OSDFlagAck identifies the Ack completion flag.
	OSDFlagAck uint8 = 0x1
	// OSDFlagOnNVRAM identifies the OnNVRAM completion flag.
	OSDFlagOnNVRAM uint8 = 0x2
	// OSDFlagOnDisk identifies the OnDisk completion flag.
	OSDFlagOnDisk uint8 = 0x4
)

// OSDRepOp is MOSDRepOp 3/1; only version 3 is admitted, the only version
// MOSDRepOp::encode_payload writes and the minimum MOSDRepOp::finish_decode
// asserts. Three correlation values are separate fields: TID is the
// Messenger header TID, the replication TID the primary assigns and
// matches the reply by (ReplicatedBackend::do_repop_reply); ReqID is the
// originating client request; From is the primary's shard, which the reply's
// PG carries back (Reply).
//
// LogEntries is the content of logbl, the primary's encoded log entries,
// carried unchanged. PGStats is a complete pg_stat_t; NewTempObject and
// DiscardTempObject are complete hobject_t structures (an hobject_t() means
// none); HitSetHistory is a complete pg_hit_set_history_t or nil when absent.
//
// The ObjectStore::Transaction is the consumer's: Middle and Data are the
// message's middle and data segments unchanged. A stock primary whose
// transaction encoding yields a separate data buffer (the aligned Tentacle
// format, selected by SERVER_TENTACLE in the peers' common features) sends
// the transaction metadata in the middle and the bulk bytes in data;
// otherwise, and for a peer it does not send the operation to, the whole
// encoding in data with an empty middle (ReplicatedBackend::generate_subop).
// A stock replica decodes from the middle when it is not empty, else from
// data, passing data in both cases (ReplicatedBackend::do_repop). An empty
// middle therefore does not mean an absent or malformed transaction.
//
// The pinned encoder asserts SERVER_OCTOPUS of the session it encodes for
// (messages/MOSDRepOp.h) and writes version 3 regardless.
type OSDRepOp struct {
	TID                              uint64
	MapEpoch, MinEpoch               uint32
	Trace                            BlkinTrace
	ReqID                            OSDReqID
	PG                               SPGID
	Object                           HObject
	AcksWanted                       uint8
	Version                          ceph.EVersion
	LogEntries                       []byte
	PGStats                          []byte
	PGTrimTo                         ceph.EVersion
	NewTempObject, DiscardTempObject []byte
	From                             ceph.PGShard
	HitSetHistory                    []byte
	PGCommittedTo                    ceph.EVersion
	Middle, Data                     []byte
}

// OSDRepOpReply is MOSDRepOpReply 2/1; version 1, inside the compat range
// but never written by a pinned encoder, is refused. TID is the Messenger
// header TID of the MOSDRepOp it answers. A stock replica sends it at
// CEPH_MSG_PRIO_HIGH (ReplicatedBackend::repop_commit), which the encoder
// writes.
type OSDRepOpReply struct {
	TID                uint64
	MapEpoch, MinEpoch uint32
	Trace              BlkinTrace
	ReqID              OSDReqID
	PG                 SPGID
	AckType            uint8
	Result             int32
	LastCompleteOnDisk ceph.EVersion
	From               ceph.PGShard
}

// Reply builds the reply to op as the MOSDRepOpReply constructor does: the
// request ID and header TID copied from op, the PG built from op's pg_t and
// the requesting primary's shard (op.From.Shard, not op.PG.Shard), and the
// replying shard from. MinEpoch is op's minimum epoch, as
// ReplicatedBackend::repop_commit passes it. AckType, Result, MapEpoch and
// LastCompleteOnDisk are the consumer's: a stock replica replies
// OSDFlagOnDisk once its store committed the transaction.
func (op OSDRepOp) Reply(from ceph.PGShard, result int32, mapEpoch uint32, ackType uint8, lastCompleteOnDisk ceph.EVersion) OSDRepOpReply {
	return OSDRepOpReply{TID: op.TID, MapEpoch: mapEpoch, MinEpoch: op.MinEpoch, ReqID: op.ReqID,
		PG: SPGID{PG: op.PG.PG, Shard: op.From.Shard}, AckType: ackType, Result: result, LastCompleteOnDisk: lastCompleteOnDisk, From: from}
}

// OSDPGPCT is MOSDPGPCT 1/1: the primary's pg_committed_to.
type OSDPGPCT struct {
	MapEpoch, MinEpoch uint32
	PG                 SPGID
	PGCommittedTo      ceph.EVersion
}

// OSDPGUpdateLogMissing is MOSDPGUpdateLogMissing 3/1; versions 1 and 2 are
// refused. From is the sending primary's shard and RepTID the replication
// TID the reply returns. Entries are complete pg_log_entry_t structures in
// list order.
type OSDPGUpdateLogMissing struct {
	MapEpoch                uint32
	PG                      SPGID
	From                    int8
	RepTID                  uint64
	Entries                 [][]byte
	MinEpoch                uint32
	PGTrimTo, PGCommittedTo ceph.EVersion
}

// OSDPGUpdateLogMissingReply is MOSDPGUpdateLogMissingReply 3/1; versions 1
// and 2 are refused. A stock replica sends it at CEPH_MSG_PRIO_HIGH
// (PrimaryLogPG::do_update_log_missing), which the encoder writes.
type OSDPGUpdateLogMissingReply struct {
	MapEpoch           uint32
	PG                 SPGID
	From               int8
	RepTID             uint64
	MinEpoch           uint32
	LastCompleteOnDisk ceph.EVersion
}

// Reply builds the reply a stock replica sends
// (PrimaryLogPG::do_update_log_missing): the PG with the primary's shard,
// the request's map epoch, minimum epoch and replication TID, and the
// replying shard from.
func (u OSDPGUpdateLogMissing) Reply(from int8, lastCompleteOnDisk ceph.EVersion) OSDPGUpdateLogMissingReply {
	return OSDPGUpdateLogMissingReply{MapEpoch: u.MapEpoch, PG: SPGID{PG: u.PG.PG, Shard: u.From}, From: from, RepTID: u.RepTID,
		MinEpoch: u.MinEpoch, LastCompleteOnDisk: lastCompleteOnDisk}
}
