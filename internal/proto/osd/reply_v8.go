package osd

import (
	"bytes"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// DecodeReplyV8 decodes the current Tentacle MOSDOpReply v8/compat2 branch.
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
func DecodeReplyV8(m message.Message, limit uint32) (decoded Reply, decodeErr error) {
	defer codec.WrapDecode("OSD reply", &decodeErr)
	var r Reply
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if _, err := boundedBytes(limit, 41, uint64(len(m.Front)), uint64(len(m.Middle)), uint64(len(m.Data))); err != nil {
		return r, err
	}
	r.RawFront, r.RawData = bytes.Clone(m.Front), bytes.Clone(m.Data)
	if m.Type != ceph.OSDOpReplyMessage || len(m.Middle) != 0 {
		return r, message.ErrFrame
	}
	if m.Version != 8 || m.CompatVersion != 2 {
		return r, wire.ErrVersion
	}
	d := wire.NewDecoderLimit(r.RawFront, limit)
	r.Object = d.String()
	r.PG = decodePG(d)
	r.Flags = d.U64()
	r.Result = int32(d.U32())
	r.LegacyVersion = decodeVersion(d)
	r.MapEpoch = d.U32()
	r.Operations = decodeOperations(d)
	r.RetryAttempt = int32(d.U32())
	decodeOperationResults(d, r.Operations)
	r.ReplayVersion = decodeVersion(d)
	r.UserVersion = d.U64()
	// v8 alone replaces v6's always-present redirect structure with a bool
	// and a conditional structure. The native empty locator uses pool -1.
	r.Redirect = Redirect{Locator: cephosd.Locator{Pool: -1, Hash: -1}}
	redirect := d.Bool()
	if redirect {
		r.Redirect = decodeRedirect(d)
		// Current native encoding derives the flag from !redirect.empty().
		if r.Redirect.Empty() {
			d.Fail(message.ErrFrame)
		}
	}
	for i := range r.Trace {
		r.Trace[i] = d.U64()
	}
	if err := d.Done(); err != nil {
		return r, err
	}
	if err := splitOperationData(r.RawData, limit, r.Operations); err != nil {
		return r, fmt.Errorf("ceph osd v8 reply operation data: %w", err)
	}
	if redirect {
		return r, cephosd.ErrRedirect
	}
	return r, nil
}
