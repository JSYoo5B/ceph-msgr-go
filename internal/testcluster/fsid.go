package testcluster

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// DaemonFSID formats an optional client pin for daemon options.
// A zero pin leaves cluster selection to the authenticated MonMap.
func DaemonFSID(pin ceph.FSID) string {
	if pin == (ceph.FSID{}) {
		return ""
	}
	return pin.String()
}
