package osd

import (
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// copyFromVectorAllowed admits a leading COPY_FROM/COPY_FROM2 followed only by
// SETXATTR/RMXATTR, and SET_REDIRECT alone.
func copyFromVectorAllowed(ops []Operation) bool {
	if len(ops) == 0 || !usesCopyFromUnion(ops[0].Code) {
		return false
	}
	if ops[0].Code == ceph.OSDOpSetRedirect {
		return len(ops) == 1
	}
	for _, later := range ops[1:] {
		if later.Code != ceph.OSDOpSetXattr && later.Code != ceph.OSDOpRemoveXattr {
			return false
		}
	}
	return true
}

func SupportedOperation(code uint16) bool { _, ok := operationRules[code]; return ok }
func writeOperation(code uint16) bool {
	return operationRules[code].mode == FlagWrite && code != ceph.OSDOpWatch
}
func fadviseFlags(code uint16) uint32 { return operationRules[code].flags & OpFadviseMask }

// ValidateOperations checks field ownership before any family-specific validation.
func ValidateOperations(ops []Operation, limit uint32) (uint64, uint64, error) {
	if len(ops) == 0 || len(ops) > MaxOperations {
		return 0, 0, ErrRequest
	}
	for _, op := range ops {
		rule, ok := operationRules[op.Code]
		if !ok {
			return 0, 0, cephosd.ErrOperation
		}
		if op.fields()&^rule.owns != 0 {
			return 0, 0, ErrRequest
		}
		if op.Flags&^rule.flags != 0 || rule.standalone && len(ops) != 1 || op.Code == ceph.OSDOpPGNLS || op.Code == ceph.OSDOpPGNLSFilter || op.Code == ceph.OSDOpScrubList {
			return 0, 0, cephosd.ErrOperation
		}
		if err := validateTruncateFields(op); err != nil {
			return 0, 0, err
		}
	}
	if err := validateChecksumCompoundWork(ops, limit); err != nil {
		return 0, 0, err
	}
	if err := validateSparseReadCompoundWork(ops, limit); err != nil {
		return 0, 0, err
	}
	var flags, total, logical uint64
	for _, op := range ops {
		size, err := operationSize(op, ops, limit, &logical)
		if err != nil {
			return 0, 0, err
		}
		if size > uint64(limit)-total {
			return 0, 0, wire.ErrLimit
		}
		total += size
		flags |= operationRules[op.Code].requestMode(op)
	}
	if err := validateStaging(ops); err != nil {
		return 0, 0, err
	}
	return flags, total, nil
}

func validateStaging(ops []Operation) error {
	var stagedDigestSize uint64
	var stagedXattr, stagedOmap, stagedAny, afterCall bool
	for _, op := range ops {
		mode := operationRules[op.Code].requestMode(op)
		if op.Code == ceph.OSDOpCall {
			if stagedAny {
				return cephosd.ErrOperation
			}
			afterCall, stagedXattr, stagedOmap = true, true, true
			stagedAny = mode == FlagWrite || op.Flags&OpFailOK != 0
			continue
		}
		if afterCall && mode == FlagRead {
			return cephosd.ErrOperation
		}
		stagedAny = stagedAny || mode == FlagWrite && (op.Code != ceph.OSDOpCreate || op.Flags&OpFailOK != 0)
		if isOmapOperation(op.Code) {
			if stagedOmap && mode == FlagRead {
				return cephosd.ErrOperation
			}
			stagedOmap = stagedOmap || mode == FlagWrite
		}
		if isXattrOperation(op.Code) {
			if stagedXattr && mode == FlagRead {
				return cephosd.ErrOperation
			}
			stagedXattr = stagedXattr || mode == FlagWrite
		}
		switch op.Code {
		case ceph.OSDOpDelete:
			stagedXattr, stagedOmap = true, true
		case ceph.OSDOpRead, ceph.OSDOpCompareExtent:
			if stagedDigestSize > 0 && op.Offset == 0 && op.Length >= stagedDigestSize {
				return cephosd.ErrOperation
			}
		case ceph.OSDOpWriteSame:
			if op.Offset == 0 && op.Length > 0 {
				stagedDigestSize = 1
			}
		case ceph.OSDOpWrite, ceph.OSDOpAppend, ceph.OSDOpWriteFull:
			boundary := op.Length
			if op.Code == ceph.OSDOpWrite && op.Offset == 0 && boundary > 0 {
				boundary = 1
			}
			if (op.Code == ceph.OSDOpWriteFull || op.Code == ceph.OSDOpAppend || op.Code == ceph.OSDOpWrite && op.Offset == 0) && boundary > 0 && (stagedDigestSize == 0 || boundary < stagedDigestSize) {
				stagedDigestSize = boundary
			}

		}
	}
	return nil
}

func operationSize(op Operation, ops []Operation, limit uint32, logical *uint64) (uint64, error) {
	if uint64(len(op.Data)) > math.MaxUint32 {
		return 0, wire.ErrLimit
	}
	switch {
	case IsWatchOperation(op.Code):
		_, n, err := validateWatchOperation(op, limit)
		return n, err
	case op.Code == ceph.OSDOpSparseRead:
		if len(ops) != 1 && !SparseReadCompound(ops) {
			return 0, cephosd.ErrOperation
		}
		return 0, validateSparseReadOperation(op, limit)
	case op.Code == ceph.OSDOpMapExt:
		return 0, validateMapExtOperation(op, limit)
	case op.Code == ceph.OSDOpChecksum:
		return checksumWidth(op.Checksum.Type), validateChecksumOperation(op, limit)
	case op.Code == ceph.OSDOpListWatchers:
		return 0, validateListWatchersOperation(op, limit)
	case op.Code == ceph.OSDOpRollback || op.Code == ceph.OSDOpListSnaps:
		_, err := validateSnapOperation(op, limit)
		return 0, err
	case op.Code == ceph.OSDOpSetChunk:
		_, n, err := validateSetChunkOperation(op, limit)
		return n, err
	case usesCopyFromUnion(op.Code):
		if !copyFromVectorAllowed(ops) {
			return 0, cephosd.ErrOperation
		}
		validate := validateCopyFromOperation
		if op.Code == ceph.OSDOpSetRedirect {
			validate = validateRedirectOperation
		}
		_, n, err := validate(op, limit)
		return n, err
	case op.Code == ceph.OSDOpCall:
		_, n, err := validateClassOperation(op, limit)
		return n, err
	case op.Code == ceph.OSDOpSetAllocHint:
		return 0, validateAllocHintOperation(op)
	case isOmapOperation(op.Code):
		_, n, err := validateOmapOperation(op, limit)
		return n, err
	case isXattrOperation(op.Code):
		_, n, err := validateXattrOperation(op, limit)
		return n, err
	}
	switch op.Code {
	case ceph.OSDOpRead:

		if op.Length > uint64(limit) {
			return 0, wire.ErrLimit
		}
		if op.Length == 0 || len(op.Data) != 0 || op.Offset > math.MaxUint64-op.Length {
			return 0, ErrRequest
		}
	case ceph.OSDOpStat:

		if op.Offset != 0 || op.Length != 0 || len(op.Data) != 0 {
			return 0, ErrRequest
		}
	case ceph.OSDOpAssertVersion:

		if op.Offset != 0 || op.Length != 0 || op.Version == 0 || len(op.Data) != 0 {
			return 0, ErrRequest
		}
	case ceph.OSDOpCompareExtent:

		if op.Length == 0 || op.Length != uint64(len(op.Data)) || op.Offset > math.MaxUint64-op.Length {
			return 0, ErrRequest
		}
	case ceph.OSDOpWriteSame:
		// The daemon expands the pattern before invoking WRITE. Bound the
		// cumulative logical work independently of the wire input budget.
		if len(op.Data) == 0 || op.Length%uint64(len(op.Data)) != 0 || op.Offset > math.MaxUint64-op.Length {
			return 0, ErrRequest
		}
		if op.Length > uint64(limit)-*logical {
			return 0, wire.ErrLimit
		}
		*logical += op.Length

	// A newer remote truncate sequence can clip the nested WRITE to
	// any smaller whole-object size while the original union is echoed.
	// Refuse every following positive full-prefix READ/CMPEXT: callers
	// do not supply that committed size, even after a staged TRUNCATE.
	case ceph.OSDOpWrite, ceph.OSDOpWriteFull, ceph.OSDOpAppend:
		// A newer remote truncate sequence can clip an offset-zero WRITE
		// below its requested length before setting a full-object digest
		// (pinned PrimaryLogPG.cc:6774-6782,6836-6840). The caller does not
		// supply that remote size: any positive prefix read may cover it.
		// WRITEFULL is not clipped; APPEND copies the current sequence.

		if op.Length != uint64(len(op.Data)) || op.Offset > math.MaxUint64-op.Length || op.Code != ceph.OSDOpWrite && op.Offset != 0 {
			return 0, ErrRequest
		}
		if op.Length > uint64(limit)-*logical {
			return 0, wire.ErrLimit
		}
		*logical += op.Length
	case ceph.OSDOpTruncate:

		if op.Length != 0 || len(op.Data) != 0 {
			return 0, ErrRequest
		}
	case ceph.OSDOpZero:

		if len(op.Data) != 0 || op.Offset > math.MaxUint64-op.Length {
			return 0, ErrRequest
		}
	default:

		if op.Offset != 0 || op.Length != 0 || len(op.Data) != 0 {
			return 0, ErrRequest
		}
	}
	// DELETE resets object state in the transaction, but a later metadata
	// read can still consult committed xattrs/OMAP (new_object keeps the
	// OMAP flag). Treat it as a staged write of both metadata kinds.

	return uint64(len(op.Data)), nil
}

// validateTruncateFields admits the extent truncate fields only where native
// CephFS clients send them (Objecter read_trunc, write_trunc and trunc).
// A size without a sequence has no effect on the OSD and is refused, as is
// the (1, all-ones) pair the OSD silently rewrites to (0, 0)
// (PrimaryLogPG.cc:6088-6093). A sequenced TRUNCATE must name its own
// offset: the OSD asserts offset == truncate_size (PrimaryLogPG.cc:6987).
func validateTruncateFields(op Operation) error {
	if op.TruncateSize == 0 && op.TruncateSequence == 0 {
		return nil
	}
	switch op.Code {
	case ceph.OSDOpRead, ceph.OSDOpWrite, ceph.OSDOpTruncate:
	default:
		return ErrRequest
	}
	if op.TruncateSequence == 0 || op.TruncateSequence == 1 && op.TruncateSize == math.MaxUint64 {
		return ErrRequest
	}
	if op.Code == ceph.OSDOpTruncate && op.Offset != op.TruncateSize {
		return ErrRequest
	}
	return nil
}
