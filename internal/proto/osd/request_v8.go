package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// These are full incarnation-aware masks from pinned Tentacle ceph_features.h.
// Their presence chooses the v8 encoder; defining this codec advertises nothing.
const featureResendOnSplitMask uint64 = 1<<21 | 1<<57
const featureServerSquidMask uint64 = 1<<49 | 1<<57

// RoutedRequest separates the caller-selected actual PG and raw object hash.
// Shard -1 is native NO_SHARD for replicated requests. Nonnegative raw shard
// IDs are framing primitives only; this codec does not implement EC I/O.
// Public Request selects this encoder only for the replicated-PG profile.
type RoutedRequest struct {
	Request
	PG    PG
	Shard int8
}

// EncodeRequestV8 independently implements the MOSDOp v8 layout from Ceph
// v20.2.4, 7f793731f1b39eb4f465e960113d2363c311b964: messages/MOSDOp.h,
// osd/osd_types.h (spg_t/osd_reqid_t), include/ceph_features.h and
// msg/Message.cc (empty three-u64 trace). LGPL-2.1; no native code copied.
// It requires NEW_OSDOP_ENCODING plus the complete RESEND_ON_SPLIT mask, and
// permits implemented NEW_OSDOPREPLY_ENCODING (bit 58) and refuses SERVER_SQUID
// (v9). Reply encoding does not change this request layout; negotiated features
// are retained in the final u64. It performs no routing,
// splitting, resend or feature advertisement. Session.Call supplies header TID;
// reqid keeps ClientInc so the daemon can derive the authenticated identity.
func EncodeRequestV8(r RoutedRequest, features uint64, limit uint32) (message.Message, error) {
	return encodeRouted(r, features, limit, 8)
}

func encodeSPG(e *wire.Encoder, pg PG, shard int8) {
	body := openStruct(e, 1, 1)
	writeSPGFields(e, ceph.PGID(pg), shard)
	closeStruct(e, body)
}
