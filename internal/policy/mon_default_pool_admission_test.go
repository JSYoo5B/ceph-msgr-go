package policy

import "testing"

// TestMonSessionsAdmitDefaultClusterMaps checks every session a stock MON or
// OSD admits by OSDMap::get_features against what a default Tentacle cluster
// can require of it: optimal CRUSH tunables (18, 25, 41, 48, 58), a HASHPSPOOL
// pool (30), a pg-upmap entry of the balancer (21) and an erasure-code rule
// (36). Ceph v20.2.4 osd/OSDMap.cc OSDMap::get_features, mon/OSDMonitor.cc
// OSDMonitor::update_msgr_features.
//
//spec:unit Messenger/CephX
func TestMonSessionsAdmitDefaultClusterMaps(t *testing.T) {
	const defaultCluster = uint64(1<<18 | 1<<21 | 1<<25 | 1<<30 | 1<<36 | 1<<41 | 1<<48 | 1<<57 | 1<<58)
	const osdMapEnc = uint64(1 << 39)
	client, _ := handshakeFeatures(1, Profile{})
	for _, row := range []struct {
		session string
		mask    uint64
		mapEnc  bool // a stock MON sends it OSDMaps, so bit 21 needs OSDMAP_ENC
	}{
		{"client control to MON", client, true},
		{"MDS role to MON", MDSMonFeatures, true},
		{"OSD role to MON", OSDMonFeatures, false}, // receives OSDMaps too; lacks OSDMAP_ENC
		{"MON role to MON peer", MonPeerFeatures, false},
		{"MON role to OSD", MonOSDPeerFeatures, false},
	} {
		if missing := defaultCluster &^ row.mask; missing != 0 {
			t.Errorf("%s: a default cluster refuses the session, missing %#x", row.session, missing)
		}
		// CRUSH_CHOOSE_ARGS shares bit 21. Without OSDMAP_ENC the MON encodes
		// a full map's CRUSH with no features at all, and CrushWrapper::encode
		// asserts there when the map has a per-pool weight-set.
		if row.mapEnc && row.mask&osdMapEnc == 0 {
			t.Errorf("%s: advertises CRUSH_CHOOSE_ARGS without OSDMAP_ENC", row.session)
		}
	}
}
