package cephmsgr_test

import (
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
)

// loadTargets is how a consumer outside the module reads a delivered
// MMDSLoadTargets: by switching on its public decoded type.
func loadTargets(m cephmsgr.MonInboundMessage) (paxos, gid uint64, targets []int32, ok bool) {
	switch v := m.Decoded.(type) {
	case cephmsgr.MonLoadTargets:
		return v.PaxosVersion, v.GlobalID, v.Targets, true
	}
	return 0, 0, nil, false
}

func TestMonLoadTargetsPublicSwitch(t *testing.T) {
	m := cephmsgr.MonInboundMessage{Decoded: cephmsgr.MonLoadTargets{PaxosVersion: 7, GlobalID: 4300, Targets: []int32{1, 2}}}
	paxos, gid, targets, ok := loadTargets(m)
	if !ok || paxos != 7 || gid != 4300 || !slices.Equal(targets, []int32{1, 2}) {
		t.Fatal(paxos, gid, targets, ok)
	}
	// The MDS role's load-targets value is a different type.
	if _, _, _, ok := loadTargets(cephmsgr.MonInboundMessage{Decoded: cephmsgr.MDSLoadTargets{}}); ok {
		t.Fatal("MDSLoadTargets matched MonLoadTargets")
	}
}
