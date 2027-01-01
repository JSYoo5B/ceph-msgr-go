package osd

import (
	"encoding/binary"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodeRequest encodes the current Tentacle v6 branch selected by the
// negotiated OBJECTLOCATOR and PGID64 bits without NEW_OSDOP_ENCODING.
// It does not advertise or implement RESEND_ON_SPLIT or perform retries.
// Session.Call supplies the header TID; the default v6 reqid deliberately
// lets the server derive identity from the authenticated peer and that TID.
func EncodeRequest(r Request, features uint64, limit uint32) (message.Message, error) {
	return encodeRouted(RoutedRequest{Request: r}, features, limit, 6)
}

// EncodeObjecterRequest keeps daemon MOSDOp at v6 while allowing
// NEW_OSDOPREPLY_ENCODING. MOSDOp.h selects the request independently
// of MOSDOpReply.h. Preserve the complete negotiated word in its tail.
func EncodeObjecterRequest(r Request, features uint64, limit uint32) (message.Message, error) {
	p, err := PrepareRequest(RoutedRequest{Request: r}, features&^featureNewOSDReply, limit, 6)
	if err != nil {
		return message.Message{}, err
	}
	p.features = features
	return p.Encode()
}

// PreparedRequest retains the validated input until Encode. Callers must
// keep borrowed operation and snapshot slices unchanged until then.
type PreparedRequest struct {
	r                                RoutedRequest
	flags, snap, dataBytes, features uint64
	frontBytes                       uint64
	limit                            uint32
	version                          uint16
}

// DataBytes returns the validated encoded data length before allocation.
func (p *PreparedRequest) DataBytes() uint64 { return p.dataBytes }

// requestFixedBytes includes the header, routing fields, locator,
// object length, operation count, snapshots, retry, features and reqid.
// The optional trace, operations and variable fields are charged separately.
func requestFixedBytes(version uint16) uint64 {
	const locator = 6 + 8 + 4 + 4 + 4 + 8
	const routing = 4 + 4 + 4 + 8 + 12 + 17
	const tail = 4 + 2 + 8 + 8 + 4 + 4 + 8 + 6 + 21
	size := uint64(message.HeaderSize + locator + routing + tail)
	if version != 6 {
		// Versioned spg and hash, reqid incarnation and three-word trace.
		size += 23
	}
	return size
}

// Keep the same conservative reply allowance across request versions.
const replyFixedBudget = message.HeaderSize + 149

// PrepareRequest checks the selected envelope, operation policy and budgets
// before allocating the wire message.
func PrepareRequest(r RoutedRequest, features uint64, limit uint32, version uint16) (PreparedRequest, error) {
	if version == 6 {
		r.Shard = -1
	}
	limit = codec.Limit(limit)
	if !r.Objecter {
		if r.Flush || r.MapSnapClone {
			return PreparedRequest{}, ErrRequest
		}
		if err := ValidateIgnoreCache(r.Request, features); err != nil {
			return PreparedRequest{}, err
		}
		if err := ValidateCacheRequest(r.Request, features); err != nil {
			return PreparedRequest{}, err
		}
	} else if version != 6 {
		return PreparedRequest{}, ErrRequest
	}
	if err := ValidateSetChunkRequest(r.Request); err != nil {
		return PreparedRequest{}, err
	}
	if err := ValidateCopyFromRequest(r.Request); err != nil {
		return PreparedRequest{}, err
	}
	if err := ValidateTierRequest(r.Request); err != nil {
		return PreparedRequest{}, err
	}
	if err := ValidateChecksumCompoundRequest(r.Request); err != nil {
		return PreparedRequest{}, err
	}
	if err := ValidateSparseReadCompoundRequest(r.Request); err != nil {
		return PreparedRequest{}, err
	}
	if (ChecksumCompound(r.Operations) || SparseReadCompound(r.Operations)) && r.Shard != -1 {
		return PreparedRequest{}, ErrRequest
	}
	if ErasureReexecutedVector(r.Operations) && r.Shard != -1 {
		return PreparedRequest{}, cephosd.ErrOperation
	}
	// A replica-directed read never names a shard: the pinned Objecter sends
	// one to a replica only on a replicated pool (osdc/Objecter.cc
	// _calc_target, pi->is_replicated()), and PrimaryLogPG::do_op serves it on
	// any shard that is not the primary without that check.
	if (r.BalanceReads || r.LocalizeReads) && r.Shard != -1 {
		return PreparedRequest{}, cephosd.ErrOperation
	}
	if (r.IgnoreCache || IsSetChunk(r.Operations) || IsTierRequest(r.Operations)) && r.Shard != -1 {
		return PreparedRequest{}, ErrRequest
	}
	switch version {
	case 6:
		if features&(featureObjectLocator|featurePGID64) != featureObjectLocator|featurePGID64 || features&featureNewOSDOp != 0 || features&featureNewOSDReply != 0 {
			return PreparedRequest{}, ErrFeatures
		}

		r.Shard = -1
		r.PG = PG{Pool: uint64(r.Locator.Pool), Seed: r.Hash}
	case 8:
		if features&(featureObjectLocator|featurePGID64|featureNewOSDOp|featureResendOnSplitMask) != featureObjectLocator|featurePGID64|featureNewOSDOp|featureResendOnSplitMask || features&featureServerSquidMask == featureServerSquidMask {
			return PreparedRequest{}, ErrFeatures
		}

	case 9:
		if !v9RequestFeatures(features) {
			return PreparedRequest{}, ErrFeatures
		}
	default:
		return PreparedRequest{}, ErrFeatures
	}
	if r.PG.Pool > math.MaxInt64 || r.PG.Pool != uint64(r.Locator.Pool) || r.Shard < -1 || r.MapEpoch == 0 || r.Locator.Pool < 0 || r.Object == "" || r.Locator.Hash != -1 || len(r.Operations) == 0 || len(r.Operations) > MaxOperations {
		return PreparedRequest{}, ErrRequest
	}
	// Include all fixed fields and length prefixes before allocating the front.
	fixed := requestFixedBytes(version)
	var traceBytes uint64
	if version == 9 {
		traceBytes = emptyOTELBytes
	}
	frontBytes, err := boundedBytes(limit, fixed, traceBytes, uint64(len(r.Locator.Key)), uint64(len(r.Locator.Namespace)), uint64(len(r.Object)), uint64(len(r.Operations))*opWireSize, uint64(len(r.Snaps))*8)
	if err != nil {
		return PreparedRequest{}, err
	}
	flags, dataBytes, err := ValidateOperations(r.Operations, limit)
	if err != nil {
		return PreparedRequest{}, err
	}
	if r.MTimeNanoseconds >= 1_000_000_000 || flags&FlagWrite == 0 && (r.MTimeSeconds != 0 || r.MTimeNanoseconds != 0) {
		return PreparedRequest{}, ErrRequest
	}
	snap, err := requestSnapshot(r.Request, flags)
	if err != nil {
		return PreparedRequest{}, err
	}
	if r.OrderSnap {
		flags |= FlagOrderSnap
	}
	if r.EnforceSnapContext {
		flags |= FlagEnforceSnapContext
	}
	full, err := requestFullFlags(r.Request, flags)
	if err != nil {
		return PreparedRequest{}, err
	}
	flags |= full
	replica, err := requestReplicaFlags(r.Request, flags)
	if err != nil {
		return PreparedRequest{}, err
	}
	flags |= replica
	ordering, err := requestOrderingFlags(r.Request, flags)
	if err != nil {
		return PreparedRequest{}, err
	}
	flags |= ordering
	if r.IgnoreCache {
		flags |= FlagIgnoreCache
	}
	if r.IgnoreOverlay {
		flags |= FlagIgnoreOverlay
	}
	if r.RetryAttempt < 0 || r.RetryAttempt > cephosd.MaxRetryAttempt {
		return PreparedRequest{}, ErrRequest
	}
	if r.RetryAttempt > 0 {
		flags |= FlagRetry
	}
	if _, err := boundedBytes(limit, frontBytes, dataBytes); err != nil {
		return PreparedRequest{}, err
	}
	replyBudget, err := boundedBytes(limit, replyFixedBudget, uint64(len(r.Object)), uint64(len(r.Operations))*ReplyOperationWireSize)
	if err != nil {
		return PreparedRequest{}, err
	}
	if _, err := operationReplyBudget(limit, replyBudget, r.Operations); err != nil {
		return PreparedRequest{}, err
	}

	return PreparedRequest{r: r, flags: flags, snap: snap, dataBytes: dataBytes, frontBytes: frontBytes, features: features, limit: limit, version: version}, nil
}

// Encode builds one complete message from a successful preparation.
func (p *PreparedRequest) Encode() (message.Message, error) {
	r := &p.r
	e := wire.Encoder{Data: make([]byte, 0, int(p.frontBytes))}
	requestFront(&e, r, p.flags, p.version)
	if err := encodeOperations(&e, r.Operations, p.limit); err != nil {
		return message.Message{}, err
	}
	data := appendOperationData(make([]byte, 0, int(p.dataBytes)), r.Operations)
	return finishRequest(&e, &r.Request, p.snap, p.features, p.version, data), nil
}

func requestFront(e *wire.Encoder, r *RoutedRequest, flags uint64, version uint16) {
	if version == 6 {
		e.U32(r.ClientInc)
		e.U32(r.MapEpoch)
		e.U32(uint32(flags | r.baseFlags()))
		e.U32(r.MTimeSeconds)
		e.U32(r.MTimeNanoseconds)
		e.U64(0) // zero reassert_version.version.
		e.U32(0) // zero reassert_version.epoch.
		encodeLocator(e, r.Locator)
		encodePG(e, r.PG)
	} else {
		encodeSPG(e, r.PG, r.Shard)
		e.U32(r.Hash)
		e.U32(r.MapEpoch)
		e.U32(uint32(flags | r.baseFlags()))
		identity := openStruct(e, 2, 2)
		e.U8(0) // authenticated entity name is restored by the server.
		e.U64(0)
		e.U64(0) // header TID supplied by Session.Call.
		e.U32(r.ClientInc)
		closeStruct(e, identity)
		e.U64(0)
		e.U64(0)
		e.U64(0) // empty native trace; always present in v8.
		if version == 9 {
			encodeEmptyOTEL(e)
		}
		e.U32(r.ClientInc)
		e.U32(r.MTimeSeconds)
		e.U32(r.MTimeNanoseconds)
		encodeLocator(e, r.Locator)

	}
	e.String(r.Object)
}

func finishRequest(e *wire.Encoder, r *Request, snap, features uint64, version uint16, data []byte) message.Message {
	e.U64(snap)
	e.U64(r.SnapSeq)
	e.U32(uint32(len(r.Snaps)))
	for _, s := range r.Snaps {
		e.U64(s)
	}
	e.U32(uint32(r.RetryAttempt)) // zero unless the caller explicitly resubmits.
	e.U64(features)
	if version == 6 {
		identity := openStruct(e, 2, 2)
		e.U8(0) // default entity_name_t type.
		e.U64(0)
		e.U64(0) // derive TID from header, set by Session.Call.
		e.U32(0) // server restores client_inc for this default reqid.
		closeStruct(e, identity)
	}
	return message.Message{Data: data, Type: ceph.OSDOpMessage, Version: version, CompatVersion: 3, Priority: 127, Front: e.Data}
}
func encodeRouted(r RoutedRequest, features uint64, limit uint32, version uint16) (message.Message, error) {
	p, err := PrepareRequest(r, features, limit, version)
	if err != nil {
		return message.Message{}, err
	}
	return p.Encode()
}

// openStruct starts a versioned structure whose payload follows directly in
// e. closeStruct takes the returned offset and fills in the payload length.
func openStruct(e *wire.Encoder, version, compat uint8) int {
	e.U8(version)
	e.U8(compat)
	e.U32(0)
	return len(e.Data)
}

func closeStruct(e *wire.Encoder, start int) {
	binary.LittleEndian.PutUint32(e.Data[start-4:], uint32(len(e.Data)-start))
}

func encodePG(e *wire.Encoder, pg PG) {
	EncodePGID(e, ceph.PGID(pg))
}

func encodeLocator(e *wire.Encoder, loc cephosd.Locator) {
	compat := uint8(3)
	if loc.Hash != -1 {
		compat = 6
	}
	body := openStruct(e, 6, compat)
	e.U64(uint64(loc.Pool))
	e.U32(math.MaxUint32) // legacy preferred OSD, none.
	e.String(loc.Key)
	e.String(loc.Namespace)
	e.U64(uint64(loc.Hash))
	closeStruct(e, body)
}

// Tentacle osdc/Objecter.cc adds KNOWN_REDIR and SUPPORTSPOOLEIO.
// FLUSH and MAP_SNAP_CLONE are source request flags from PrimaryLogPG.
func (r Request) baseFlags() uint64 {
	if !r.Objecter {
		return cephosd.FlagOnDisk | FlagReturnVec
	}
	flags := uint64(cephosd.FlagOnDisk | 0x400000 | 0x8000000)
	if r.Flush {
		flags |= 0x40000
	}
	if r.MapSnapClone {
		flags |= 0x80000
	}
	return flags
}
