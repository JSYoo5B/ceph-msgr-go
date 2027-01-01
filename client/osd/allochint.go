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
	// AllocHintSequentialWrite hints at sequential writes.
	AllocHintSequentialWrite AllocHintFlags = 1 << iota
	// AllocHintRandomWrite hints that the object has the random write access pattern.
	AllocHintRandomWrite
	// AllocHintSequentialRead hints that the object has the sequential read access pattern.
	AllocHintSequentialRead
	// AllocHintRandomRead hints that the object has the random read access pattern.
	AllocHintRandomRead
	// AllocHintAppendOnly hints that the object has the append only access pattern.
	AllocHintAppendOnly
	// AllocHintImmutable hints that the object is immutable.
	AllocHintImmutable
	// AllocHintShortLived hints that the object is short lived.
	AllocHintShortLived
	// AllocHintLongLived hints that the object is long lived.
	AllocHintLongLived
	// AllocHintCompressible hints that the object is compressible.
	AllocHintCompressible
	// AllocHintIncompressible hints that the object is incompressible.
	AllocHintIncompressible
	// AllocHintLog hints that the object has the log access pattern.
	// The client sends bit 1024 unchanged. Releases before Tentacle do not
	// define it.
	AllocHintLog
)

// AllocHint is the active union for SetAllocHint. The reply echoes it.
type AllocHint struct {
	ExpectedObjectSize, ExpectedWriteSize uint64
	Flags                                 AllocHintFlags
}
