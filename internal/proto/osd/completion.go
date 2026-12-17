package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

type outputPolicy struct{ success bool }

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
// are checked without their success output. The OSD client and the MDS
// daemon role's object traffic validate every reply with it.
func ValidateReply(input Request, reply Reply, redirect bool) error {
	flags, _, err := ValidateOperations(input.Operations, ^uint32(0))
	if err != nil {
		return err
	}
	return validateCompletion(input, reply, redirect, flags)
}

// ValidateReply checks a response against the actual PG and completion mode
// captured at preparation. The caller keeps the borrowed input unchanged.
func (p PreparedRequest) ValidateReply(reply Reply, redirect bool) error {
	input := p.r.Request
	input.Hash = p.r.PG.Seed
	return validateCompletion(input, reply, redirect, p.flags)
}

// clearedWriteOutput identifies a possible post-execution RETURNVEC
// overflow. An ordinary guard can also return -EOVERFLOW, but it never
// produces output. CALL retains the original output length in its union.
func clearedWriteOutput(op OperationResult) bool {
	if op.Result != -75 || op.PayloadLength != 0 {
		return false
	}
	switch op.Code {
	case ceph.OSDOpCall:
		return op.Class.OutputLength != 0
	case ceph.OSDOpRead:
		return op.Length != 0
	case ceph.OSDOpStat, ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs,
		ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues,
		ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapGetHeader:
		return true
	}
	return false
}

// outputPrefix bounds the operations whose output can be validated as
// successful. PrimaryLogPG::do_osd_ops stops at an ordinary failure, but
// execute_ctx checks write output sizes after all operations ran.
func outputPrefix(input Request, reply Reply, redirect bool, flags uint64) int {
	if redirect {
		return 0
	}
	if reply.Result >= 0 {
		return len(reply.Operations)
	}
	overflow := reply.Result == -75 && flags&FlagWrite != 0 && reply.Flags&FlagReturnVec != 0
	cleared := false
	for i, op := range reply.Operations {
		if overflow && clearedWriteOutput(op) {
			cleared = true
			continue
		}
		if op.Result < 0 && input.Operations[i].Flags&OpFailOK == 0 {
			return i
		}
	}
	if cleared {
		return len(reply.Operations)
	}
	return 0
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
	prefix := outputPrefix(input, reply, redirect, flags)
	for i, requested := range input.Operations {
		op := reply.Operations[i]
		normalizedZero := requested.Code == ceph.OSDOpZero && op.Code == ceph.OSDOpTruncate
		length := requested.Length
		if requested.Code == ceph.OSDOpAssertVersion {
			length = requested.Version
		}
		// The OSD trims a WRITE that extends an object past a newer
		// truncation and echoes the shortened extent (PrimaryLogPG.cc:6768-6777).
		shortExtent := requested.Code == ceph.OSDOpRead || requested.Code == ceph.OSDOpCompareExtent || requested.Code == ceph.OSDOpWrite
		if op.Code != requested.Code && !normalizedZero || op.Flags&(OpExclusive|OpFailOK) != requested.Flags&(OpExclusive|OpFailOK) || uint64(len(op.Data)) != uint64(op.PayloadLength) {
			return errors.New("OSD reply operation differs from request or payload metadata")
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
		success := i < prefix && op.Result >= 0 && (reply.Result >= 0 || op.PayloadLength != 0)
		failedRead := requested.Code == ceph.OSDOpRead && i == prefix && requested.Flags&OpFailOK == 0
		rawFailure := !redirect && op.Result < 0 && (failedRead || requested.Code == ceph.OSDOpCall && i <= prefix)
		if !success && op.PayloadLength != 0 && !rawFailure {
			return errFailedOutput
		}
		switch requested.Code {
		case ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpOmapCompare,
			ceph.OSDOpOmapSetValues, ceph.OSDOpOmapSetHeader, ceph.OSDOpOmapClear, ceph.OSDOpOmapRemoveKeys, ceph.OSDOpOmapRemoveKeyRange:
			if err := validateOmapReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs, ceph.OSDOpCompareXattr, ceph.OSDOpSetXattr, ceph.OSDOpRemoveXattr:
			if err := validateXattrReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpCall:
			if err := validateClassReply(requested, op); err != nil {
				return err
			}
			continue
		case ceph.OSDOpSetAllocHint:
			if err := validateAllocHintReply(requested, op); err != nil {
				return err
			}
			continue
		case ceph.OSDOpRollback:
			if err := validateRollbackReply(requested, op); err != nil {
				return err
			}
			continue
		case ceph.OSDOpWatch, ceph.OSDOpNotify, ceph.OSDOpNotifyAck:
			if err := validateWatchReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpSparseRead:
			if err := validateSparseReadReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpMapExt:
			if err := validateMapExtReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpChecksum:
			if err := validateChecksumReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpListWatchers:
			if err := validateListWatchersReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		case ceph.OSDOpWriteSame:
			if err := validateWriteSameReply(requested, op); err != nil {
				return err
			}
			continue
		case ceph.OSDOpCopyFrom, ceph.OSDOpCopyFrom2, ceph.OSDOpSetRedirect:
			if err := validateCopyFromReply(requested, op); err != nil {
				return err
			}
			continue
		case ceph.OSDOpListSnaps:
			if err := validateListSnapsReply(requested, op, outputPolicy{success: success}); err != nil {
				return err
			}
			continue
		}
		if op.Offset != requested.Offset || op.Length > length || !shortExtent && op.Length != length || op.TruncateSize != requested.TruncateSize || op.TruncateSequence != requested.TruncateSequence || op.Xattr != (cephosd.XattrResult{}) {
			return errors.New("OSD reply extent differs from request")
		}
		switch requested.Code {
		case ceph.OSDOpRead:
			// A local read sets the extent length to the bytes returned; a read
			// the OSD proxies to a manifest object's redirect target echoes
			// the requested length instead (observed live, Tentacle 20.2.4).
			if uint64(op.PayloadLength) > requested.Length || success && uint64(op.PayloadLength) != op.Length && op.Length != requested.Length {
				return errors.New("OSD read reply exceeds requested length or has inconsistent output")
			}
		case ceph.OSDOpStat:
			if op.PayloadLength > 16 || success && op.PayloadLength != 16 {
				return errors.New("OSD stat reply has invalid size and mtime output")
			}
		case ceph.OSDOpIsdirty:
			// ISDIRTY encodes one bool (1 byte) into its output; a successful
			// read returns exactly that, a failed one returns nothing.
			if op.PayloadLength > 1 || success && op.PayloadLength != 1 {
				return errors.New("OSD isdirty reply has invalid dirty-flag output")
			}
		default:
			if op.PayloadLength != 0 {
				return errors.New("OSD mutation/guard reply has unsupported output")
			}
		}
	}
	return nil
}
