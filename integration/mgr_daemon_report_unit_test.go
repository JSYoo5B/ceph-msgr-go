package integration_test

import (
	_ "embed"
	"encoding/json"
	"os"
	"testing"
)

// TestMgrReportDigestsMatchNativeProvenance keeps the embedded digests equal
// to the native provenance they were copied from.
func TestMgrReportDigestsMatchNativeProvenance(t *testing.T) {
	raw, err := os.ReadFile("../internal/proto/mgr/testdata/mgr-report-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var proof struct {
		Commit   string `json:"ceph_commit"`
		Fixtures map[string]struct {
			Hex     string             `json:"bytes_hex"`
			Decoded nativeDigestRecord `json:"decoded"`
		} `json:"fixtures"`
	}
	var copied struct {
		Commit  string                        `json:"ceph_commit"`
		Digests map[string]nativeDigestRecord `json:"digests"`
	}
	if json.Unmarshal(raw, &proof) != nil || json.Unmarshal(mgrReportNativeDigests, &copied) != nil || proof.Commit != copied.Commit || len(copied.Digests) != 2 {
		t.Fatal("native digest sources")
	}
	for name, c := range copied.Digests {
		p, ok := proof.Fixtures[name]
		if !ok || p.Hex != c.Hex || p.Decoded.Statfs != c.Statfs {
			t.Fatal("embedded digest differs from the native provenance", name)
		}
	}
}
