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
	// CallRead sets the request READ flag for a class method.
	CallRead CallMode = CallMode(1)
	// CallWrite sets the request WRITE flag for a class method.
	CallWrite CallMode = CallMode(2)
)

// ClassInput is the active union for Call; Operation.Data holds the
// method input. Class and Method are 1-255 bytes without NUL. Mode is
// required. MaxOutputBytes is a positive local receipt budget, not a remote
// limit. FailOK preserves the failed method's result and allows the vector
// to continue. Any writes staged by the failed method still commit if the
// vector commits, even if the caller declared read mode.
//
// A CALL may follow guards, reads, a non-FAILOK Create and non-FAILOK
// read-mode CALLs. This permits an exclusive create before an initializer
// or a lock assertion before an update. A CALL after a FAILOK CALL, a
// write-mode CALL or any other staged write is rejected. A read or guard
// after a CALL is also rejected. Both cases return cephosd.ErrOperation.
// A method reads length and digest from staged state but data bytes from
// committed storage. On Tentacle a write method followed by a full read
// caused the primary to repeat repairs without replying. Read mode declares the method registered read-only; declaring a
// write method as read mode voids that protection. The first failing non-FAILOK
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

func classWireInput(input ClassInput) osdproto.ClassInput {
	return osdproto.ClassInput{Class: input.Class, Method: input.Method, Mode: uint8(input.Mode), MaxOutputBytes: input.MaxOutputBytes}
}
