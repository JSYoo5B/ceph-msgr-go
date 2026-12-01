package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The admission answer follows the declared capability and the exact
// selector.
func TestOSDPathAdmissionAnswersOnlyForItsCapabilities(t *testing.T) {
	base := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3",
		"CEPH_MSGR_TEST_OSD_PROFILE": "replicated-pg-v8", "CEPH_MSGR_TEST_RUNTIME": "container", "CEPH_MSGR_TEST_IP_FAMILY": "4",
		"CEPH_MSGR_TEST_RUN": "^TestCephOSDReplicatedRecoveryBackfillIntegration$", "CEPH_MSGR_TEST_CAPABILITIES": "osd-recovery-paths"}
	load := func(change map[string]string) (profile, error) {
		env := copyProfileEnv(base)
		for key, value := range change {
			env[key] = value
		}
		return loadProfile(func(name string) string { return env[name] })
	}
	answer := func(p profile, capability string) (bool, error) {
		out := t.TempDir()
		c := &fixtureCluster{profile: p}
		if err := c.osdPathAdmission(context.Background(), out, []string{"1", capability}); err != nil {
			return false, err
		}
		data, err := os.ReadFile(filepath.Join(out, osdPathAdmissionFile))
		var got struct {
			Capability string `json:"capability"`
			Admitted   bool   `json:"admitted"`
		}
		if err != nil || json.Unmarshal(data, &got) != nil || got.Capability != capability {
			t.Fatal("admission receipt", err, string(data))
		}
		return got.Admitted, nil
	}
	p, err := load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if admitted, err := answer(p, "osd-recovery-paths"); err != nil || !admitted {
		t.Fatal("declared osd-recovery-paths not admitted", admitted, err)
	}
	if _, err := answer(p, "osd-upmap"); err == nil {
		t.Fatal("a capability of another control was answered")
	}
	// A broad suite of the topology declares nothing and admits none.
	suite, err := load(map[string]string{"CEPH_MSGR_TEST_RUN": "", "CEPH_MSGR_TEST_CAPABILITIES": ""})
	if err != nil {
		t.Fatal(err)
	}
	for _, capability := range []string{"osd-recovery-paths"} {
		if admitted, err := answer(suite, capability); err != nil || admitted {
			t.Fatal("a broad suite admitted", capability, admitted, err)
		}
	}
	// A capability of another control is not answered.
	if _, err := answer(p, "osd-heartbeat"); err == nil {
		t.Fatal("a capability this control does not answer for was answered")
	}
}
