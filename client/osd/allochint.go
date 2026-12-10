package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// SetAllocHint records an advisory allocation hint in the object's
// object_info and passes it to the object store. Like other writes it creates
// a missing object, advances the object version and requires ONDISK on
// success. The native librados builder always adds FAILOK; this client sends
// only the flags the caller sets.
const SetAllocHint Opcode = Opcode(ceph.OSDOpSetAllocHint)

// AllocHintFlags are the pinned CEPH_OSD_ALLOC_HINT_FLAG_* bits. Unknown
// bits are rejected before transmission.
type AllocHintFlags uint32

const (
	AllocHintSequentialWrite AllocHintFlags = 1 << iota
	AllocHintRandomWrite
	AllocHintSequentialRead
	AllocHintRandomRead
	AllocHintAppendOnly
	AllocHintImmutable
	AllocHintShortLived
	AllocHintLongLived
	AllocHintCompressible
	AllocHintIncompressible
	AllocHintLog
)

// AllocHint is the active union for SetAllocHint. The reply echoes it.
type AllocHint struct {
	ExpectedObjectSize, ExpectedWriteSize uint64
	Flags                                 AllocHintFlags
}
