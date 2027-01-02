package policy

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The caller's CRUSH statement adds four offered bits to OSD sessions. It
// requires nothing of the peer, reaches no other role and brings in none of
// the features that share a purpose or a bit pattern with them.
func TestDefaultCrushFeaturesAreOptInAndOSDOnly(t *testing.T) {
	const crush = uint64(1<<18 | 1<<25 | 1<<41 | 1<<48)
	for _, role := range []uint8{1, 2, 4, 16} {
		for _, base := range []Profile{{}, {PG: true}, {Reply: true}, {Request: true}, {Reply: true, OSDCache: true}, {MonMaps: true, MonCache: true}} {
			selected := base
			selected.OSDCrush = true
			supported, required := handshakeFeatures(role, base)
			gotSupported, gotRequired := handshakeFeatures(role, selected)
			if role == 4 {
				if supported&crush != 0 {
					t.Fatalf("OSD profile %+v offers CRUSH features without the opt-in: %#x", base, supported)
				}
				supported |= crush
			}
			if gotSupported != supported || gotRequired != required {
				t.Fatalf("role %d profile %+v: got %#x/%#x, want %#x/%#x", role, base, gotSupported, gotRequired, supported, required)
			}
		}
	}
}

// A default map requires the four bits and CRUSH_TUNABLES5 (58). An MSR rule
// adds 38 and 57.
func TestDefaultCrushHandshakeAdmission(t *testing.T) {
	const (
		defaultMap = messenger.RequiredFeatures | 1<<18 | 1<<25 | 1<<30 | 1<<41 | 1<<48 | 1<<58
		msr        = uint64(1<<38 | 1<<57)
	)
	for _, tc := range []struct {
		name     string
		profile  Profile
		required uint64
		accept   bool
	}{
		{"v8 reply without the opt-in", Profile{Reply: true}, defaultMap, false},
		{"v9 request without the opt-in", Profile{Request: true}, defaultMap, false},
		{"v8 reply", Profile{Reply: true, OSDCrush: true}, defaultMap, true},
		{"v9 request", Profile{Request: true, OSDCrush: true}, defaultMap, true},
		{"v6 reply lacks chooseleaf_stable", Profile{PG: true, OSDCrush: true}, defaultMap, false},
		{"MSR rule", Profile{Reply: true, OSDCrush: true}, defaultMap | msr, false},
		{"MSR rule for v9", Profile{Request: true, OSDCrush: true}, defaultMap | msr, false},
	} {
		for _, mode := range []messenger.ConnectionMode{messenger.CRCMode, messenger.SecureMode} {
			t.Run(fmt.Sprintf("mode%d/%s", mode, tc.name), func(t *testing.T) {
				profile := featureAdmissionProfile{role: 4, selection: tc.profile}
				profile.supported, profile.required = handshakeFeatures(4, tc.profile)
				checkFeatureAdmission(t, profile, mode, ^uint64(0), tc.required, tc.accept)
			})
		}
	}
}

func TestDaemonDefaultCrushAdmission(t *testing.T) {
	const crush = 1<<18 | 1<<25 | 1<<41 | 1<<48 | 1<<58
	const admission = 1<<30 | 1<<31 | 1<<36
	if DaemonOSDCrush(false) != 0 || DaemonOSDCrush(true) != crush {
		t.Fatal("daemon CRUSH offer must add exactly the five opt-in bits")
	}
	for name, offer := range map[string]uint64{"MDS": MDSOSDFeatures, "objecter": OSDObjecterFeatures, "cluster": OSDClusterFeatures, "heartbeat": OSDHeartbeatFeatures} {
		if offer&crush != 0 || offer&(1<<38) != 0 {
			t.Fatal(name, "advertises unselected CRUSH features")
		}
		if name != "heartbeat" && offer&admission != admission {
			t.Fatal(name, "lacks primary, EC or hash admission")
		}
	}
}
