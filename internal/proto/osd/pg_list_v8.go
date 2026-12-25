package osd

import (
	"bytes"
	"math"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodePGListRequestV8 implements dedicated head-only PGNLS in MOSDOp v8.
// Independently written from Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964: osdc/Objecter.h (pg_read),
// messages/MOSDOp.h (v8 and get_object_locator), and osd/osd_types.h.
// LGPL-2.1 sources; no implementation copied. Actual PG and the separate raw
// hash both use the caller's explicit PG.Seed for this PG operation. An empty
// object selects native object_locator_t's explicit-hash variant. This is not
// object placement, a pool scan, split handling or automatic resubmission.
// NEW_OSDOPREPLY_ENCODING changes only the final negotiated-feature u64 here;
// SERVER_SQUID remains unsupported because it would select a v9 request.
func EncodePGListRequestV8(r PGListRequest, features uint64, limit uint32) (message.Message, error) {
	if features&(featureObjectLocator|featurePGID64|featureNewOSDOp|featureResendOnSplitMask) != featureObjectLocator|featurePGID64|featureNewOSDOp|featureResendOnSplitMask || features&featureServerSquidMask == featureServerSquidMask {
		return message.Message{}, ErrFeatures
	}
	return encodePGList(r, features, limit, 8)
}

func encodePGList(r PGListRequest, features uint64, limit uint32, version uint16) (message.Message, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if r.MapEpoch == 0 || r.PG.Pool > math.MaxInt64 || r.Count == 0 && r.scrub == nil || r.MaxOutputBytes < MinPGListBytes || r.MaxOutputBytes > limit {
		return message.Message{}, ErrRequest
	}
	cursor := r.Cursor
	if len(cursor) == 0 {
		cursor = initialPGCursor()
	}
	// v8 is 23 bytes larger than the corresponding v6 request: versioned spg
	// and raw hash, preserved reqid incarnation and fixed three-u64 trace.
	fixed := uint64(227)
	if version != 6 {
		fixed += 23
	}
	var traceBytes uint64
	if version == 9 {
		traceBytes = emptyOTELBytes
	}
	code, payload, err := pgListPayload(r, cursor)
	if err != nil {
		return message.Message{}, err
	}
	if _, err := boundedBytes(limit, fixed, traceBytes, uint64(len(r.Namespace)), uint64(len(payload))); err != nil {
		return message.Message{}, err
	}
	if _, err := boundedBytes(limit, 232, uint64(r.MaxOutputBytes)); err != nil {
		return message.Message{}, err
	}
	if _, err := DecodePGCursor(cursor); err != nil && r.scrub == nil {
		return message.Message{}, err
	}

	shard := int8(-1)
	if r.Erasure && version != 6 {
		if r.Shard > 127 {
			return message.Message{}, ErrRequest
		}
		shard = int8(r.Shard)
	}
	input := RoutedRequest{PG: r.PG, Shard: shard, Request: Request{Hash: r.PG.Seed, MapEpoch: r.MapEpoch, ClientInc: r.ClientInc, Locator: cephosd.Locator{Pool: int64(r.PG.Pool), Namespace: r.Namespace, Hash: int64(r.PG.Seed)}}}
	e := wire.Encoder{}
	requestFront(&e, &input, FlagRead|flagPGOp, version)
	e.U16(1)
	e.U16(code)
	e.U32(0)
	e.U64(r.Count) // pgls.count; zero for SCRUBLS
	e.U32(r.StartEpoch)
	e.U64(0)
	e.U64(0)
	e.U32(uint32(len(payload)))
	return finishRequest(&e, &input.Request, cephosd.NoSnap, features, version, bytes.Clone(payload)), nil
}
