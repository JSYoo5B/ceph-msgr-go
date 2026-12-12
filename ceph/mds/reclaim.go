package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ReclaimReply is a decoded MClientReclaimReply, the MDS's answer to a
// reclaim: the signed result (zero on success), the OSD map epoch the MDS
// had when it removed the target, for the caller's blocklist wait, and the
// target's addresses. An empty address list with result zero means the MDS
// found no session with that uuid, which the native client reports as
// ENOENT.
type ReclaimReply struct {
	Result    int32
	Epoch     uint32
	Addresses []ceph.Address
}
