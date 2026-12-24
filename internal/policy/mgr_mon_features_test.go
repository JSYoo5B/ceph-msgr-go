package policy

import "testing"

// TestMgrMonFeaturesLeaveOSDMapsUnencoded pins the bits of the native
// OSDMap::SIGNIFICANT_FEATURES (v21.2.2 osd/OSDMap.h). A session that lacks
// one makes a stock MON re-encode every OSDMap for it, and that encoder
// asserts on content the session cannot carry.
//
//spec:unit Messenger/CephX
func TestMgrMonFeaturesLeaveOSDMapsUnencoded(t *testing.T) {
	const significant = uint64(1<<2 | 1<<9 | 1<<11 | 1<<13 | 1<<16 | 1<<21 | 1<<28 | 1<<31 | 1<<39 | 1<<43 | 1<<50 | 1<<52 | 1<<56 | 1<<57 | 1<<58 | 1<<59)
	if osdMapFeatures != significant&^(1<<52) {
		t.Fatalf("Tentacle OSDMap bits %#x, native %#x", osdMapFeatures, significant&^(1<<52))
	}
	supported, _ := handshakeFeatures(1, Profile{MonMgr: true})
	if missing := significant &^ supported; missing != 0 {
		t.Fatalf("MGR role's MON session lacks OSDMap bits %#x", missing)
	}
}
