package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ChecksumCompound identifies only the new multi-operation checksum subset.
// Standalone checksum requests and every other vector retain their own policy.
// The subset admits CHECKSUM, READ, STAT, ASSERT_VER and CMPEXT on the head of
// a replicated primary, without FAILOK, CALL, mutations, snapshots, replica
// reads, EC placement or resubmission. The summed CHECKSUM, READ and CMPEXT
// lengths must fit the frame limit, so a small digest output cannot multiply
// the logical read bound. A whole-object CHECKSUM has no length to add and is
// refused. Tentacle stops at the first ordinary negative
// operation and keeps earlier output (osd/PrimaryLogPG.cc do_osd_ops and
// execute_ctx), so the aggregate must equal that result and later operations
// must be untouched; a missing-object refusal may leave every per-op result
// zero, which is kept without attributing an executed prefix. Checksum values
// are decoded only after the whole reply validates.
func ChecksumCompound(ops []Operation) bool {
	if len(ops) < 2 {
		return false
	}
	for i := range ops {
		op := &ops[i]
		if op.Code == ceph.OSDOpChecksum {
			return true
		}
	}
	return false
}

func validateChecksumCompoundShape(ops []Operation) error {
	for i := range ops {
		op := &ops[i]
		switch op.Code {
		case ceph.OSDOpChecksum, ceph.OSDOpRead, ceph.OSDOpStat, ceph.OSDOpAssertVersion, ceph.OSDOpCompareExtent:
		default:
			return cephosd.ErrOperation
		}
		if op.Checksum.WholeObject {
			return cephosd.ErrOperation
		}
		// No FAILOK, CALL or staged mutation can make the terminal boundary
		// ambiguous. Retain only the hints this opcode already implements.
		if op.Flags & ^fadviseFlags(op.Code) != 0 {
			return cephosd.ErrOperation
		}
	}
	return nil
}

func validateChecksumCompoundWork(ops []Operation, limit uint32) error {
	if !ChecksumCompound(ops) {
		return nil
	}
	if err := validateChecksumCompoundShape(ops); err != nil {
		return err
	}
	var work, input uint64
	for i := range ops {
		op := &ops[i]
		var read, bytes uint64
		switch op.Code {
		case ceph.OSDOpChecksum:
			read, bytes = op.Length, checksumWidth(op.Checksum.Type)
		case ceph.OSDOpRead:
			read = op.Length
		case ceph.OSDOpCompareExtent:
			read, bytes = op.Length, uint64(len(op.Data))
		}
		if read > uint64(limit)-work || bytes > uint64(limit)-input {
			return wire.ErrLimit
		}
		work, input = work+read, input+bytes
	}
	return nil
}

// ValidateChecksumCompoundRequest checks only the new request's head/primary
// scope. Existing cache, snapshot, ordering and per-operation validators still
// run; this does not broaden any of them or infer remote object state.
func ValidateChecksumCompoundRequest(r Request) error {
	if !ChecksumCompound(r.Operations) {
		return nil
	}
	if err := validateChecksumCompoundShape(r.Operations); err != nil {
		return err
	}
	if r.ReadSnap != 0 && r.ReadSnap != cephosd.NoSnap || r.BalanceReads || r.LocalizeReads || r.RetryAttempt != 0 {
		return ErrRequest
	}
	return nil
}

// ChecksumCompoundPrefix returns the server-reported completed prefix of an
// already validated compound reply. Empty EOF output is not an execution bit;
// an early aggregate error with all-zero per-op results has no known prefix.
func ChecksumCompoundPrefix(r Reply) int {
	prefix, _ := compoundExecution(r)
	return prefix
}

// validateChecksumCompoundReply preserves successful output before an ordinary
// failure without treating an unexecuted rval=0 as success. The caller checks
// object/PG/TID/attempt identity and exact raw payload splitting first.
// Protocol behaviour was determined from Ceph v20.2.4
// 7f793731f1b39eb4f465e960113d2363c311b964:
// PrimaryLogPG.cc:8205-8213,4310-4321,9183-9222; osd_types.cc:7408-7415;
// include/types.h:617-621.
// The upstream sources are LGPL-2.1. The Go implementation is independent.
func validateChecksumCompoundReply(requested []Operation, reply Reply) error {
	if !ChecksumCompound(requested) || len(requested) != len(reply.Operations) {
		return cephosd.ErrOperation
	}
	if err := validateChecksumCompoundShape(requested); err != nil {
		return err
	}
	return validateCompoundReply(requested, reply)
}
