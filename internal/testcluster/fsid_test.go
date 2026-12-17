package testcluster

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"testing"
)

func TestDaemonFSID(t *testing.T) {
	if got := DaemonFSID(ceph.FSID{}); got != "" {
		t.Fatal(got)
	}
	pin := ceph.FSID{1}
	if got := DaemonFSID(pin); got != pin.String() {
		t.Fatal(got)
	}
}
