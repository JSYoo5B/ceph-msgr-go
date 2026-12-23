package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// Both read-only compound shapes stop at the first failure. An aggregate
// error without a failed operation supplies no evidence of execution.
func compoundExecution(r Reply) (prefix int, terminal bool) {
	for i, op := range r.Operations {
		if op.Result < 0 {
			return i, true
		}
	}
	if r.Result < 0 {
		return 0, false
	}
	return len(r.Operations), false
}

func validateCompoundReply(ops []Operation, reply Reply) error {
	prefix, terminal := compoundExecution(reply)
	if terminal && reply.Result != reply.Operations[prefix].Result {
		return errors.New("OSD compound aggregate contradicts its terminal operation")
	}
	for i, requested := range ops {
		op := reply.Operations[i]
		if err := validateReplyIdentity(requested, op); err != nil {
			return err
		}
		if i > prefix || i == prefix && !terminal {
			if op.Result != 0 || op.PayloadLength != 0 || !compoundEcho(requested, op) {
				return errors.New("OSD compound unexecuted or ambiguous operation changed its input or returned output")
			}
			continue
		}
		// Only a terminal READ may keep bytes after a digest failure.
		policy := outputPolicy{success: i < prefix, raw: i == prefix && requested.Code == ceph.OSDOpRead}
		if err := validateReplyOutput(requested, op, policy); err != nil {
			return err
		}
	}
	return nil
}

func compoundEcho(requested Operation, op OperationResult) bool {
	if requested.Code == ceph.OSDOpChecksum {
		return op.Offset == requested.Offset && op.Length == requested.Length &&
			op.Checksum == (ChecksumResult{ChunkSize: requested.Checksum.ChunkSize, Type: requested.Checksum.Type}) &&
			op.TruncateSize == 0 && op.TruncateSequence == 0
	}
	return extentMatches(requested, op, true)
}
