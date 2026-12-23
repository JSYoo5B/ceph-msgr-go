package osd

import (
	"testing"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
)

//spec:unit OSD daemon control and heartbeat
func TestOSDMonitorSubscriptions(t *testing.T) {
	f := newFakeOSDMon(t, "3", "3")
	dialTestOSDDaemon(t, f, "3")
	f.CheckSubscription(t, 1, cephmon.MonSubscription{Topic: "monmap"})
}
