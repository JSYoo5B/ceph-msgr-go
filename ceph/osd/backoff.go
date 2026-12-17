package osd

// Independently implemented from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MOSDBackoff.h,
// osd/osd_types.h (spg_t), common/hobject.{h,cc}, include/rados.h and
// osdc/Objecter.cc:3835-3920. LGPL-2.1 sources; no implementation copied.

// MOSDBackoff operations (CEPH_OSD_BACKOFF_OP_*): an OSD sends BLOCK and
// UNBLOCK, and a client acknowledges a BLOCK with ACK_BLOCK.
const (
	// BackoffBlock asks the client to pause requests in a range.
	BackoffBlock uint8 = 1
	// BackoffAckBlock acknowledges the blocked range.
	BackoffAckBlock uint8 = 2
	// BackoffUnblock releases a blocked range.
	BackoffUnblock uint8 = 3
)
