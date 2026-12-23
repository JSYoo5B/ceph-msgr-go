package mgr

import (
	"testing"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

//spec:unit MGR daemon MON channel
func TestMgrMonitorSubscriptions(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(daemontest.Bounded(t), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	f.CheckSubscription(t, 1, cephmon.MonSubscription{Topic: "mgrmap"}, cephmon.MonSubscription{Topic: "monmap"})

	// Digest delivery is opt-in on the admitted session.
	if err := testMonitor(t, d).Subscribe(daemontest.Bounded(t), []cephmon.SubscribeItem{{What: "mgrdigest"}}); err != nil {
		t.Fatal(err)
	}
	f.CheckSubscription(t, 2, cephmon.MonSubscription{Topic: "mgrdigest"})
}
