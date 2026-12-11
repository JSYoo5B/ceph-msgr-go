package mon

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// StatfsReplyResult is the packed ceph_mon_statfs_reply.
type StatfsReplyResult struct {
	FSID                         ceph.FSID
	Version                      uint64
	KB, KBUsed, KBAvail, Objects uint64
}
