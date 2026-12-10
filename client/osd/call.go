package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// Call invokes a RADOS object class method. The class name, method name and
// input bytes are raw caller inputs; this layer adds no class-specific schema.
const Call Opcode = Opcode(ceph.OSDOpCall)

// CallMode selects only the request READ or WRITE flag and whether a
// mutation ModificationTime is admitted. The Tentacle OSD classifies the
// method by its registered flags, so a read-mode call to a write method still
// executes as a write; every sent CALL keeps the uncertain-outcome contract and
// is never resent.
type CallMode uint8

const (
	CallRead  CallMode = CallMode(osdproto.ClassRead)
	CallWrite CallMode = CallMode(osdproto.ClassWrite)
)

// ClassInput is the active union for Call; Operation.Data holds the
// method input. Class and Method are 1-255 bytes without NUL. Mode is
// required. MaxOutputBytes is a positive local receipt budget, not a remote
// limit. FAILOK is not yet supported for Call. A CALL may follow guards,
// reads, a non-FAILOK Create and read-mode CALLs in the same vector, the
// native forms of an exclusive create before a class initializer and of a
// lock assertion (read mode) before a class update. A CALL after a write-mode
// CALL or any other staged write, and any read or guard after a CALL, is
// rejected with ErrUnsupportedOperation: a method's data reads take their
// length and full-object digest from the transaction's staged state but their
// bytes from committed storage, and a write method followed by a full-reading
// method made live Tentacle repair the primary copy in a loop without
// replying. Read mode declares the method registered read-only; declaring a
// write method as read mode voids that protection. The first failing
// operation aborts the vector, later operations return result 0 and no
// output, and the aggregate result is the last executed operation's return.
//
// Results: the method's signed return is the per-op Result (positive values
// are preserved) and its output is Data. In a vector that stages a write,
// Tentacle refuses an operation's output above osd_max_write_op_reply_len (64
// bytes by default, per operation) with -EOVERFLOW and does not commit.
// Unknown classes or methods, classes outside the server's load list and
// missing capabilities are server refusals returned unchanged.
type ClassInput struct {
	Class, Method  string
	Mode           CallMode
	MaxOutputBytes uint32
}

// ClassResult preserves the echoed cls union. OutputLength is the method
// output length recorded by the OSD; it can exceed PayloadLength only when an
// -EOVERFLOW write-reply bound cleared the output.
type ClassResult struct {
	ClassLength, MethodLength, Argc uint8
	InputLength                     uint32
	OutputLength                    uint64
}

func classWireInput(input ClassInput) osdproto.ClassInput {
	return osdproto.ClassInput{Class: input.Class, Method: input.Method, Mode: uint8(input.Mode), MaxOutputBytes: input.MaxOutputBytes}
}
