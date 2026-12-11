package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// ReclaimReply is a decoded MClientReclaimReply: the signed result, the OSD
// map epoch the MDS had when the target was removed, and the target's
// addresses (empty when the MDS found no session with that uuid).
type ReclaimReply struct {
	Result    int32
	Epoch     uint32
	Addresses []ceph.Address
}
