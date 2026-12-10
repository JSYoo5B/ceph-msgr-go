package mon_test

import (
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// loadTargets is how a consumer outside the module reads a delivered
// MMDSLoadTargets: by switching on its public decoded type.
func loadTargets(m mon.InboundMessage) (paxos, gid uint64, targets []int32, ok bool) {
	switch v := m.Decoded.(type) {
	case mon.LoadTargets:
		return v.PaxosVersion, v.GlobalID, v.Targets, true
	}
	return 0, 0, nil, false
}

func TestMonLoadTargetsPublicSwitch(t *testing.T) {
	m := mon.InboundMessage{Decoded: mon.LoadTargets{PaxosVersion: 7, GlobalID: 4300, Targets: []int32{1, 2}}}
	paxos, gid, targets, ok := loadTargets(m)
	if !ok || paxos != 7 || gid != 4300 || !slices.Equal(targets, []int32{1, 2}) {
		t.Fatal(paxos, gid, targets, ok)
	}
	// The MDS role's load-targets value (mds.LoadTargets, the codec's
	// type) is a different type.
	if _, _, _, ok := loadTargets(mon.InboundMessage{Decoded: mdsproto.LoadTargets{}}); ok {
		t.Fatal("the MDS role's LoadTargets matched mon.LoadTargets")
	}
}
