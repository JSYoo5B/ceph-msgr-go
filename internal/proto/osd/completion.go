package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// outputPolicy states what an operation's output is: a complete result, raw
// bytes bounded by the request, or, when neither is set, forbidden.
type outputPolicy struct{ success, raw, cleared bool }

func (p outputPolicy) refuses(op OperationResult) bool {
	return !p.success && !p.raw && (op.PayloadLength != 0 || len(op.Data) != 0)
}

// Aggregate codes that refuse a vector after all of its operations ran.
const (
	noSpaceResult  int32 = -28
	overflowResult int32 = -75
	quotaResult    int32 = -122
)

var errFailedOutput = errors.New("failed OSD operation returned output")

// RequiresOnDisk reports the minimum completion bit for a successful reply.
// Besides write-mode operations, SET_CHUNK, the cache flush/evict family and
// the manifest TIER_FLUSH/TIER_EVICT request native ONDISK while retaining
// READ encoding. The pinned cache no-op/read and transaction-commit paths
// both complete with ONDISK, and the dedup TIER_FLUSH reply is sent right
// after its transaction is submitted; the bit alone neither identifies a state
// change nor establishes crash persistence.
// Signed negative replies remain server results, not successful completion.
func RequiresOnDisk(ops []Operation, mode uint64) bool {
	if mode&FlagWrite != 0 {
		return true
	}
	for _, op := range ops {
		switch op.Code {
		case ceph.OSDOpSetChunk, ceph.OSDOpCacheFlush, ceph.OSDOpCacheTryFlush, ceph.OSDOpCacheEvict, ceph.OSDOpTierFlush, ceph.OSDOpTierEvict:
			return true
		}
	}
	return false
}

// ValidateReply checks a decoded reply against the request it answers: the
// object, actual PG, retry attempt and operation vector it echoes, the
// completion the operations require and each operation's result and output
// shape. redirect marks a reply that carries a redirect, whose operations
// are checked without their success output. Client and daemon object sessions use it for reply validation.
func ValidateReply(input Request, reply Reply, redirect bool) error {
	flags, _, err := ValidateOperations(input.Operations, ^uint32(0))
	if err != nil {
		return err
	}
	return validateCompletion(input, reply, redirect, flags)
}

// ValidateReply checks a response against the actual PG and completion mode
// captured at preparation. The caller keeps the borrowed input unchanged.
func (p *PreparedRequest) ValidateReply(reply Reply, redirect bool) error {
	input := p.r.Request
	input.Hash = p.r.PG.Seed
	return validateCompletion(input, reply, redirect, p.flags)
}

// clearedWriteOutput identifies a possible post-execution RETURNVEC
// overflow. An ordinary guard can also return -EOVERFLOW, but it never
// produces output. The union does not separate the two: it keeps the original
// output length after a local execution and echoes the request when the vector
// was proxied.
func clearedWriteOutput(op OperationResult) bool {
	if op.Result != overflowResult || op.PayloadLength != 0 {
		return false
	}
	switch op.Code {
	case ceph.OSDOpCall, ceph.OSDOpRead, ceph.OSDOpStat, ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs,
		ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues,
		ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapGetHeader:
		return true
	}
	return false
}

// executedVector locates the operations of a reply that can carry output.
type executedVector struct {
	// prefix operations ran to completion; the one at prefix, if any, is the
	// ordinary failure that stopped the vector.
	prefix int
	// laterReads admits bounded bytes on READs from prefix on.
	laterReads bool
}

// executedOperations derives what ran from the aggregate and the per-operation
// results alone, because the union can be an unmodified request echo.
// PrimaryLogPG::do_osd_ops stops at an ordinary failure. Three refusals come
// after the whole vector ran: the RETURNVEC bound, which clears the oversized
// outputs, and a full pool or quota answered to FULL_TRY, which keeps all of
// them. An erasure-coded primary fetches every READ before it evaluates the
// first, so READs after a failed READ keep their bytes. A chunked manifest
// proxies a READ-only vector in parts and reports a failed part only in the
// aggregate.
func executedOperations(input Request, reply Reply, redirect bool, flags uint64) executedVector {
	if redirect {
		return executedVector{}
	}
	if reply.Result >= 0 {
		return executedVector{prefix: len(reply.Operations)}
	}
	write := flags&FlagWrite != 0
	overflow := write && reply.Result == overflowResult && reply.Flags&FlagReturnVec != 0
	cleared := false
	onlyReads := true
	for i, op := range reply.Operations {
		onlyReads = onlyReads && input.Operations[i].Code == ceph.OSDOpRead
		if overflow && clearedWriteOutput(op) {
			cleared = true
			continue
		}
		if op.Result < 0 && input.Operations[i].Flags&OpFailOK == 0 {
			return executedVector{prefix: i, laterReads: input.Operations[i].Code == ceph.OSDOpRead}
		}
	}
	full := write && input.FullTry && (reply.Result == noSpaceResult || reply.Result == quotaResult)
	if cleared || full {
		return executedVector{prefix: len(reply.Operations)}
	}
	return executedVector{laterReads: onlyReads}
}

// output returns the policy for operation i. Bytes of a failed operation are
// raw: bounded by the request, never decoded as a result.
func (v executedVector) output(i int, requested Operation, reply Reply) outputPolicy {
	op := reply.Operations[i]
	policy := outputPolicy{success: i < v.prefix && op.Result >= 0 && (reply.Result >= 0 || op.PayloadLength != 0)}
	switch requested.Code {
	case ceph.OSDOpRead:
		policy.raw = v.laterReads && i >= v.prefix
	case OpCopyGet:
		// A missing source can still return recent request IDs.
		policy.raw = i == 0 && reply.Result == -2
	case ceph.OSDOpCall, ceph.OSDOpGetXattrs:
		// A method can fail with output, and GETXATTRS encodes its map
		// even when reading the attributes failed.
		policy.raw = op.Result < 0 && i <= v.prefix
	}
	return policy
}

// outputLengthMatches checks the output length the OSD stores in the GETXATTR
// and CALL unions. A duplicate reply and a proxied operation keep the
// request's zero, and an overflow clears the output but not the length.
func outputLengthMatches(length uint64, op OperationResult) bool {
	return length == uint64(op.PayloadLength) || length == 0 || op.Result == overflowResult && op.PayloadLength == 0
}

// extentLengthMatches checks the extent length of a read that returned n
// bytes. A local execution stores n; a duplicate reply and a proxied
// operation keep the requested length.
func extentLengthMatches(requested Operation, length, n uint64) bool {
	return n <= requested.Length && (length == n || length == requested.Length)
}

func validateCompletion(input Request, reply Reply, redirect bool, flags uint64) error {
	if reply.Object != input.Object || reply.PG.Pool != uint64(input.Locator.Pool) || reply.PG.Seed != input.Hash || reply.RetryAttempt != input.RetryAttempt || len(reply.Operations) != len(input.Operations) {
		return errors.New("OSD reply does not match request identity or operations")
	}
	if !redirect && reply.Result >= 0 && RequiresOnDisk(input.Operations, flags) && !reply.OnDisk() {
		return errors.New("OSD reply lacks requested ONDISK completion")
	}
	if !redirect && ChecksumCompound(input.Operations) {
		return validateChecksumCompoundReply(input.Operations, reply)
	}
	if !redirect && SparseReadCompound(input.Operations) {
		return validateSparseReadCompoundReply(input.Operations, reply)
	}
	// Tentacle v20.2.4 src/osd/PrimaryLogPG.cc:4287-4311 and
	// src/messages/MOSDOpReply.h clear outdata on a committed update
	// without RETURNVEC. READ and CALL keep their executed lengths.
	mayClear := !redirect && reply.Result == 0 && flags&FlagWrite != 0 && input.baseFlags()&FlagReturnVec == 0
	executed := executedOperations(input, reply, redirect, flags)
	for i, requested := range input.Operations {
		op := reply.Operations[i]
		if err := validateReplyIdentity(requested, op); err != nil {
			return err
		}
		// Tentacle stops a vector on an ordinary failed operation. Only
		// FAILOK can retain a negative per-op result in a successful vector.
		// A contradictory success is not an execution/durability receipt.
		// ceph/ceph/blob/7f793731f1b39eb4f465e960113d2363c311b964/src/osd/PrimaryLogPG.cc#L8205
		// ceph/ceph/blob/7f793731f1b39eb4f465e960113d2363c311b964/src/osd/PrimaryLogPG.cc#L9188
		// A successful dedup TIER_FLUSH is answered through reply_op_error
		// and keeps the handler's per-op EAGAIN (tierFlushDeferredSuccess).
		if !redirect && reply.Result >= 0 && op.Result < 0 && requested.Flags&OpFailOK == 0 && !tierFlushDeferredSuccess(input.Operations, reply.Result, op.Result) {
			return errors.New("OSD successful vector contains a failed ordinary operation")
		}
		policy := outputPolicy{}
		if !redirect {
			policy = executed.output(i, requested, reply)
			policy.cleared = mayClear && op.PayloadLength == 0
		}
		if err := validateReplyOutput(requested, op, policy); err != nil {
			return err
		}
	}
	return nil
}

func validateReplyIdentity(requested Operation, op OperationResult) error {
	normalizedZero := requested.Code == ceph.OSDOpZero && op.Code == ceph.OSDOpTruncate
	if op.Code != requested.Code && !normalizedZero || op.Flags&(OpExclusive|OpFailOK) != requested.Flags&(OpExclusive|OpFailOK) || uint64(len(op.Data)) != uint64(op.PayloadLength) {
		return errors.New("OSD reply operation differs from request or payload metadata")
	}
	return nil
}

// Redirects and unexecuted operations forbid output but still check the union.
func validateReplyOutput(requested Operation, op OperationResult, policy outputPolicy) error {
	if policy.refuses(op) {
		return errFailedOutput
	}
	switch requested.Code {
	case ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapCompare,
		ceph.OSDOpOmapSetValues, ceph.OSDOpOmapSetHeader, ceph.OSDOpOmapClear, ceph.OSDOpOmapRemoveKeys, ceph.OSDOpOmapRemoveKeyRange:
		return validateOmapReply(requested, op, policy)
	case ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs, ceph.OSDOpCompareXattr, ceph.OSDOpSetXattr, ceph.OSDOpRemoveXattr:
		return validateXattrReply(requested, op, policy)
	case ceph.OSDOpCall:
		return validateClassReply(requested, op, policy)
	case ceph.OSDOpSetAllocHint:
		return validateAllocHintReply(requested, op)
	case ceph.OSDOpRollback:
		return validateRollbackReply(requested, op)
	case ceph.OSDOpWatch, ceph.OSDOpNotify, ceph.OSDOpNotifyAck:
		return validateWatchReply(requested, op, policy)
	case ceph.OSDOpSparseRead:
		return validateSparseReadReply(requested, op, policy)
	case ceph.OSDOpMapExt:
		return validateMapExtReply(requested, op, policy)
	case ceph.OSDOpChecksum:
		return validateChecksumReply(requested, op, policy)
	case ceph.OSDOpListWatchers:
		return validateListWatchersReply(requested, op, policy)
	case ceph.OSDOpWriteSame:
		return validateWriteSameReply(requested, op)
	case OpCopyGet:
		if op.Offset != uint64(requested.CopyGet.MaxBytes) || op.Length != 0 || op.TruncateSize != 0 || op.TruncateSequence != 0 {
			return errors.New("COPY_GET union differs")
		}
		if policy.success || len(op.Data) > 0 {
			data, err := DecodeCopyData(op.Data)
			if err != nil {
				return err
			}
			if uint64(len(data.Data)) > uint64(requested.CopyGet.MaxBytes) {
				return errors.New("COPY_GET exceeds requested size")
			}
		}
		return nil
	case ceph.OSDOpCopyFrom, ceph.OSDOpCopyFrom2, ceph.OSDOpSetRedirect:
		return validateCopyFromReply(requested, op)
	case ceph.OSDOpListSnaps:
		return validateListSnapsReply(requested, op, policy)
	default:
		return validateExtentReply(requested, op, policy)
	}
}

func extentMatches(requested Operation, op OperationResult, exact bool) bool {
	length := requested.Length
	if requested.Code == ceph.OSDOpAssertVersion {
		length = requested.Version
	}
	// The OSD trims a WRITE that extends an object past a newer
	// truncation and echoes the shortened extent (PrimaryLogPG.cc:6768-6777).
	shortExtent := requested.Code == ceph.OSDOpRead || requested.Code == ceph.OSDOpCompareExtent || requested.Code == ceph.OSDOpWrite

	return op.Offset == requested.Offset && op.Length <= length && (op.Length == length || !exact && shortExtent) &&
		op.TruncateSize == requested.TruncateSize && op.TruncateSequence == requested.TruncateSequence && op.Xattr == (cephosd.XattrResult{})
}

func validateExtentReply(requested Operation, op OperationResult, policy outputPolicy) error {
	if !extentMatches(requested, op, false) {
		return errors.New("OSD reply extent differs from request")
	}
	switch requested.Code {
	case ceph.OSDOpRead:
		// A local read sets the extent length to the bytes returned; a read
		// the OSD proxies to a manifest object's redirect target echoes
		// the requested length instead (observed live, Tentacle 20.2.4).
		if uint64(op.PayloadLength) > requested.Length || policy.success && !policy.cleared && !extentLengthMatches(requested, op.Length, uint64(op.PayloadLength)) {
			return errors.New("OSD read reply exceeds requested length or has inconsistent output")
		}
	case ceph.OSDOpStat:
		if op.PayloadLength > 16 || policy.success && op.PayloadLength != 16 {
			return errors.New("OSD stat reply has invalid size and mtime output")
		}
	case ceph.OSDOpIsdirty:
		// ISDIRTY encodes one bool (1 byte) into its output; a successful
		// read returns exactly that, a failed one returns nothing.
		if op.PayloadLength > 1 || policy.success && op.PayloadLength != 1 {
			return errors.New("OSD isdirty reply has invalid dirty-flag output")
		}
	default:
		if op.PayloadLength != 0 {
			return errors.New("OSD mutation/guard reply has unsupported output")
		}
	}
	return nil
}
