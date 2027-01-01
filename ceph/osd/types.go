package osd

import (
	"errors"
)

// OSD reply completion flags (CEPH_OSD_FLAG_ACK, _ONNVRAM, _ONDISK) of an
// MOSDOpReply and the one-byte MOSDRepOp and MOSDRepOpReply fields.
// A stock replica reports ONDISK from its store's commit callback. These
// untyped bits fit both field widths and are independent of Messenger ACKs.
const (
	// FlagAck identifies the Ack completion flag.
	FlagAck = 0x0001
	// FlagOnNVRAM identifies the OnNVRAM completion flag.
	FlagOnNVRAM = 0x0002
	// FlagOnDisk identifies the OnDisk completion flag.
	FlagOnDisk = 0x0004
)

// NoSnap is CEPH_NOSNAP: the head snap id, and the head entry ID in a
// snapshot listing.
const NoSnap uint64 = ^uint64(0) - 1

// MaxRetryAttempt bounds an explicit resubmission count (RetryAttempt).
const MaxRetryAttempt int32 = 1 << 16

// ErrOperation rejects unknown opcodes, flags and unsupported compound
// combinations before object-request transmission. Stray input variants
// return ErrRequest. In Tentacle, offset-zero
// READ/CMPEXT after a possible full write can compare committed bytes with a
// staged digest; these combinations are conservatively rejected. A remote
// newer truncate sequence can shorten an offset-zero WRITE, so any later
// positive offset-zero READ/CMPEXT is refused after that WRITE, even when its
// requested length is smaller than the write payload. OMAP and xattr reads
// after a staged write of the same metadata kind or a DELETE, which may read
// committed rather than staged state, are rejected the same way.
var ErrOperation = errors.New("ceph osd: unsupported operation")

// ErrRedirect accompanies a decoded redirect reply. The routing layer may
// inspect it; the library never follows a redirect automatically.
var ErrRedirect = errors.New("ceph osd: automatic redirect unsupported")
