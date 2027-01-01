package policy

import "testing"

// Bits 9, 11 and 13 select 64-bit PGs and versioned pool records. This does
// not start a subscription or advertise map application/CRUSH placement.
// ceph/ceph/blob/7f793731f1b39eb4f465e960113d2363c311b964/src/include/ceph_features.h#L95
// ceph/ceph/blob/7f793731f1b39eb4f465e960113d2363c311b964/src/osd/OSDMap.cc#L3334
func TestMONMapFeaturesKeepImplementedCapabilitiesScoped(t *testing.T) {
	const mapBits = uint64(1<<9 | 1<<11 | 1<<13)
	const objectLocator = uint64(1 << 8)
	// MON additions to the default client profile. CRUSH_V2 (36) and SERVER_REEF (31) are
	// also sent to OSDs for EC rules and primary overrides.
	const admission = uint64(1<<18 | 1<<21 | 1<<25 | 1<<30 | 1<<39 | 1<<41 | 1<<48 | 1<<58)
	const sharedAdmission = uint64(1<<36 | 1<<31)
	// Unsupported client features and encoder sentinels.
	const unimplemented = uint64(1<<10 | 1<<12 | 1<<38 | 1<<43 | 1<<56 | 1<<62 | 1<<63)
	for _, test := range []struct {
		name string
		role uint8
		want uint64
	}{
		{"MON", 1, Features | admission | sharedAdmission | mapBits},
		{"MGR", 16, Features},
		{"OSD", 4, Features | objectLocator | mapBits | sharedAdmission},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := featuresForRole(test.role)
			if got != test.want || got&unimplemented != 0 {
				t.Fatalf("%s advertises unsupported wire capabilities: got %#x want %#x", test.name, got, test.want)
			}
			if test.role != 1 && got&admission != 0 {
				t.Fatal("MON client mask leaked into another peer role")
			}
		})
	}
	if featuresForRole(16)&sharedAdmission != 0 {
		t.Fatal("CRUSH_V2 admission bit reached the MGR role")
	}
	if Features&mapBits != 0 || Features&admission != 0 || Features&sharedAdmission != 0 {
		t.Fatal("MON-specific additions changed the common feature mask")
	}
}
