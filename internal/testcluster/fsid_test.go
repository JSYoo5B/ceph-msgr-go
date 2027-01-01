package testcluster

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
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
