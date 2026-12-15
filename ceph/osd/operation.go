package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// OperationUnionSize is the size of the ceph_osd_op union (include/rados.h):
// the extent arm, offset, length, truncate_size and truncate_seq, is the
// largest.
const OperationUnionSize = 28

// Locator is an object_locator_t: the pool, the locator key, the
// namespace and the explicit hash (-1 for none).
type Locator struct {
	Pool      int64
	Key       string
	Namespace string
	Hash      int64 // -1 means no explicit locator hash.
}

// RawOperation is one ceph_osd_op of a received MOSDOp: opcode, flags,
// the opcode-specific union (include/rados.h) as written, and the input
// bytes its payload_len names in the data segment.
type RawOperation struct {
	Code    uint16
	Flags   uint32
	Union   [OperationUnionSize]byte
	Payload []byte
}

// ReplyOperation is one operation of an MOSDOpReply: the ceph_osd_op
// it answers (a stock OSD returns the request's opcode, flags and union),
// the operation's signed result and its output, whose length becomes
// payload_len.
type ReplyOperation struct {
	Code   uint16
	Flags  uint32
	Union  [OperationUnionSize]byte
	Result int32
	Output []byte
}
