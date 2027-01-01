package mon

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// StatfsReplyResult is the packed ceph_mon_statfs_reply. The sizes are in
// KiB. Version is the committed map version. The MGR statistics can lag
// the cluster by the reporting period.
type StatfsReplyResult struct {
	FSID                         ceph.FSID
	Version                      uint64
	KB, KBUsed, KBAvail, Objects uint64
}
