package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// DecodeReplyV8 decodes the MOSDOpReply v8 branch and compatible extensions.
// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964 messages/MOSDOpReply.h and
// msg/Message.cc (LGPL-2.1; no upstream implementation copied).
// The caller must require negotiated NEW_OSDOPREPLY_ENCODING before selecting
// this decoder. Implementing a codec alone does not authorize advertising it.
//
// This reply contains pg_t, not spg_t, reqid or client incarnation. Header TID
// is its transaction identity; request-side shard/identity metadata must remain
// available to the caller rather than being fabricated from the reply.
// Signed aggregate/per-operation results and completion flags remain raw.
// Its tail is a boolean followed by a redirect structure only when true; the
// unconditional v6 redirect structure is not accepted as v8.
func DecodeReplyV8(m message.Message, limit uint32) (Reply, error) {
	return decodeReply(m, limit, 8, false)
}
