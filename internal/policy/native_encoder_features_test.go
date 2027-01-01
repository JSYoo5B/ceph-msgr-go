package policy

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestNativeEncoderFeatureMasks(t *testing.T) {
	data, err := os.ReadFile("../../tools/native_features.h")
	if err != nil {
		t.Fatal(err)
	}
	supported, _ := handshakeFeatures(4, Profile{})
	// Offline vectors predate the CRUSH_V2 admission bit. MDS v6 and early request-only
	// v8 vectors also predate HASHPSPOOL admission.
	// Retained payload vectors also omit the two client map bits.
	const mapEncoding = 1<<11 | 1<<13
	// The retained masks also predate primary upmap admission.
	base := supported &^ (1<<31 | 1<<36 | mapEncoding)
	mon, _ := handshakeFeatures(1, Profile{})
	masks := map[string]uint64{
		"OSDFeatures":                   base,
		"replicatedPGV8Features":        base | (replicatedPGV8Features &^ (1 << 30)),
		"replicatedPGReplyV8Features":   base | replicatedPGReplyV8Features,
		"replicatedPGRequestV9Features": base | replicatedPGRequestV9Features,
		"MDSMonFeatures":                MDSMonFeatures &^ (mapEncoding | 1<<31 | 1<<21 | 1<<39),
		"MDSOSDFeatures":                MDSOSDFeatures &^ (DaemonOSDMapAdmissionFeatures | 1<<11 | 1<<13),
		"MDSPeerFeatures":               MDSPeerFeatures,
		"MgrOSDPeerFeatures":            MgrOSDPeerFeatures,
		"MgrOSDPeerRequiredFeatures":    MgrOSDPeerRequiredFeatures,
		"MonClientPeerFeatures":         MonClientPeerFeatures,
		"MonMDSPeerFeatures":            MonMDSPeerFeatures,
		"MonMgrPeerFeatures":            MonMgrPeerFeatures,
		"MonOSDPeerFeatures":            MonOSDPeerFeatures &^ (1<<21 | 1<<30),
		"MonPeerFeatures":               MonPeerFeatures &^ (1<<30 | 1<<ceph.FeatureServerUmbrella),
		// The retained OSD-to-MON requests predate bit 39. It selects
		// map encoding on the return path, not these request payloads.
		"OSDMonFeatures":     OSDMonFeatures &^ (1<<31 | 1<<39),
		"OSDPublicFeatures":  OSDPublicFeatures,
		"offlineMonFeatures": mon &^ (1<<31 | mapEncoding | 1<<36 | 1<<30 | 1<<21 | 1<<39),
	}
	if strings.Count(string(data), "constexpr std::uint64_t ") != len(masks) {
		t.Fatal("native feature set differs from policy table")
	}
	for name, mask := range masks {
		var bits []string
		for i := 0; i < 64; i++ {
			if mask>>i&1 != 0 {
				bits = append(bits, fmt.Sprint(i))
			}
		}
		want := fmt.Sprintf("// Bits %s\nconstexpr std::uint64_t %s = 0x%016xULL;", strings.Join(bits, ", "), name, mask)
		if !strings.Contains(string(data), want) {
			t.Error(want)
		}
	}
}
