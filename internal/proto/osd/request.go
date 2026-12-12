package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodeRequest encodes the current Tentacle v6 branch selected by the
// negotiated OBJECTLOCATOR and PGID64 bits without NEW_OSDOP_ENCODING.
// It does not advertise or implement RESEND_ON_SPLIT or perform retries.
// Session.Call supplies the header TID; the default v6 reqid deliberately
// lets the server derive identity from the authenticated peer and that TID.
func EncodeRequest(r Request, features uint64, limit uint32) (message.Message, error) {
	if features&(featureObjectLocator|featurePGID64) != featureObjectLocator|featurePGID64 || features&featureNewOSDOp != 0 || features&featureNewOSDReply != 0 {
		return message.Message{}, ErrFeatures
	}
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if err := ValidateIgnoreCache(r, features); err != nil {
		return message.Message{}, err
	}
	if err := ValidateCacheRequest(r, features); err != nil {
		return message.Message{}, err
	}
	if err := ValidateSetChunkRequest(r); err != nil {
		return message.Message{}, err
	}
	if err := ValidateCopyFromRequest(r); err != nil {
		return message.Message{}, err
	}
	if err := ValidateTierRequest(r); err != nil {
		return message.Message{}, err
	}
	if err := ValidateChecksumCompoundRequest(r); err != nil {
		return message.Message{}, err
	}
	if err := ValidateSparseReadCompoundRequest(r); err != nil {
		return message.Message{}, err
	}
	if r.MapEpoch == 0 || r.Locator.Pool < 0 || r.Object == "" || r.Locator.Hash != -1 || len(r.Operations) == 0 || len(r.Operations) > MaxOperations {
		return message.Message{}, ErrRequest
	}
	// Include all fixed fields and length prefixes before allocating the front.
	const fixed = 41 + 4 + 4 + 4 + 8 + 12 + 6 + 8 + 4 + 4 + 4 + 8 + 17 + 4 + 2 + 8 + 8 + 4 + 4 + 8 + 6 + 21
	frontBytes, err := boundedBytes(limit, fixed, uint64(len(r.Locator.Key)), uint64(len(r.Locator.Namespace)), uint64(len(r.Object)), uint64(len(r.Operations))*opWireSize, uint64(len(r.Snaps))*8)
	if err != nil {
		return message.Message{}, err
	}
	flags, dataBytes, err := ValidateOperations(r.Operations, limit)
	if err != nil {
		return message.Message{}, err
	}
	if r.MTimeNanoseconds >= 1_000_000_000 || flags&FlagWrite == 0 && (r.MTimeSeconds != 0 || r.MTimeNanoseconds != 0) {
		return message.Message{}, ErrRequest
	}
	snap, err := requestSnapshot(r, flags)
	if err != nil {
		return message.Message{}, err
	}
	if r.OrderSnap {
		flags |= FlagOrderSnap
	}
	if r.EnforceSnapContext {
		flags |= FlagEnforceSnapContext
	}
	full, err := requestFullFlags(r, flags)
	if err != nil {
		return message.Message{}, err
	}
	flags |= full
	replica, err := requestReplicaFlags(r, flags)
	if err != nil {
		return message.Message{}, err
	}
	flags |= replica
	ordering, err := requestOrderingFlags(r, flags)
	if err != nil {
		return message.Message{}, err
	}
	flags |= ordering
	if r.IgnoreCache {
		flags |= FlagIgnoreCache
	}
	if r.IgnoreOverlay {
		flags |= FlagIgnoreOverlay
	}
	if r.RetryAttempt < 0 || r.RetryAttempt > cephosd.MaxRetryAttempt {
		return message.Message{}, ErrRequest
	}
	if r.RetryAttempt > 0 {
		flags |= FlagRetry
	}
	if _, err := boundedBytes(limit, frontBytes, dataBytes); err != nil {
		return message.Message{}, err
	}
	replyBudget, err := boundedBytes(limit, 190, uint64(len(r.Object)), uint64(len(r.Operations))*(opWireSize+4))
	if err != nil {
		return message.Message{}, err
	}
	if _, err := operationReplyBudget(limit, replyBudget, r.Operations); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(r.ClientInc)
	e.U32(r.MapEpoch)
	e.U32(uint32(flags | cephosd.FlagOnDisk | FlagReturnVec))
	e.U32(r.MTimeSeconds)
	e.U32(r.MTimeNanoseconds)
	e.U64(0) // zero reassert_version.version.
	e.U32(0) // zero reassert_version.epoch.
	encodeLocator(&e, r.Locator)
	encodePG(&e, PG{Pool: uint64(r.Locator.Pool), Seed: r.Hash})
	e.String(r.Object)
	encodeOperations(&e, r.Operations, limit)
	e.U64(snap)
	e.U64(r.SnapSeq)
	e.U32(uint32(len(r.Snaps)))
	for _, s := range r.Snaps {
		e.U64(s)
	}
	e.U32(uint32(r.RetryAttempt)) // zero unless the caller explicitly resubmits.
	e.U64(features)
	identity := wire.Encoder{}
	identity.U8(0) // default entity_name_t type.
	identity.U64(0)
	identity.U64(0) // derive TID from header, set by Session.Call.
	identity.U32(0) // server restores client_inc for this default reqid.
	e.Struct(2, 2, identity.Data)
	data := appendOperationData(make([]byte, 0, int(dataBytes)), r.Operations)
	return message.Message{Data: data, Type: ceph.OSDOpMessage, Version: 6, CompatVersion: 3, Priority: 127, Front: e.Data}, nil
}

func encodePG(e *wire.Encoder, pg PG) {
	e.U8(1)
	e.U64(pg.Pool)
	e.U32(pg.Seed)
	e.U32(math.MaxUint32) // legacy preferred OSD, none.
}

func encodeLocator(e *wire.Encoder, loc cephosd.Locator) {
	body := wire.Encoder{}
	body.U64(uint64(loc.Pool))
	body.U32(math.MaxUint32) // legacy preferred OSD, none.
	body.String(loc.Key)
	body.String(loc.Namespace)
	body.U64(uint64(loc.Hash))
	compat := uint8(3)
	if loc.Hash != -1 {
		compat = 6
	}
	e.Struct(6, compat, body.Data)
}
