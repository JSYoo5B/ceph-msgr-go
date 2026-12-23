package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The admission answer follows the declared capability and the exact
// selector, and the heartbeat capability does not reach another topology.
func TestOSDPathAdmissionAnswersOnlyForItsCapabilities(t *testing.T) {
	base := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3",
		"CEPH_MSGR_TEST_OSD_PROFILE": "replicated-pg-v8", "CEPH_MSGR_TEST_RUNTIME": "container", "CEPH_MSGR_TEST_IP_FAMILY": "4",
		"CEPH_MSGR_TEST_RUN": "^TestCephOSDHeartbeatClusterNetworkIntegration$", "CEPH_MSGR_TEST_CAPABILITIES": "osd-heartbeat"}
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
	if admitted, err := answer(p, "osd-heartbeat"); err != nil || !admitted {
		t.Fatal("declared osd-heartbeat not admitted", admitted, err)
	}
	if admitted, err := answer(p, "osd-recovery-paths"); err != nil || admitted {
		t.Fatal("undeclared osd-recovery-paths admitted", admitted, err)
	}
	if _, err := answer(p, "osd-upmap"); wrongRefusal(t, err, "invalid OSD path admission request") {
		t.Fatal("a capability of another control was answered")
	}
	// A broad suite of the topology declares nothing and admits neither.
	suite, err := load(map[string]string{"CEPH_MSGR_TEST_RUN": "", "CEPH_MSGR_TEST_CAPABILITIES": ""})
	if err != nil {
		t.Fatal(err)
	}
	for _, capability := range []string{"osd-heartbeat", "osd-recovery-paths"} {
		if admitted, err := answer(suite, capability); err != nil || admitted {
			t.Fatal("a broad suite admitted", capability, admitted, err)
		}
	}
	recovery, err := load(map[string]string{"CEPH_MSGR_TEST_RUN": "^TestCephOSDErasureRecoveryBackfillIntegration$", "CEPH_MSGR_TEST_CAPABILITIES": "osd-recovery-paths"})
	if err != nil {
		t.Fatal(err)
	}
	if admitted, err := answer(recovery, "osd-recovery-paths"); err != nil || !admitted || recovery.admits(capOSDHeartbeat) {
		t.Fatal("declared osd-recovery-paths not admitted alone", admitted, err)
	}
	for name, change := range map[string]map[string]string{
		"one-OSD topology":  {"CEPH_MSGR_TEST_OSD_REPLICAS": "1"},
		"four-OSD topology": {"CEPH_MSGR_TEST_OSD_REPLICAS": "4"},
		"mapped IPv6":       {"CEPH_MSGR_TEST_MAPPED_IPV6": "1"},
		"undeclared":        {"CEPH_MSGR_TEST_CAPABILITIES": ""},
		"broad selector":    {"CEPH_MSGR_TEST_RUN": "^TestCephOSD.*Integration$"},
	} {
		if p, err := load(change); err == nil && p.admits(capOSDHeartbeat) {
			t.Fatal("osd-heartbeat admitted on", name)
		}
	}
	// Both cells of the three-replica topology admit it.
	for name, change := range map[string]map[string]string{
		"CRC IPv4 host":         {"CEPH_MSGR_TEST_RUNTIME": "host", "CEPH_MSGR_TEST_CONNECTION_MODE": "crc", "CEPH_MSGR_TEST_KEY_TYPE": "aes", "CEPH_MSGR_TEST_SERVICE_CIPHER": "aes"},
		"secure IPv6 container": {"CEPH_MSGR_TEST_IP_FAMILY": "6"},
	} {
		if p, err := load(change); err != nil || !p.admits(capOSDHeartbeat) {
			t.Fatal("osd-heartbeat refused on", name, err)
		}
	}
}

// A heartbeat request outside its capability, or out of order, is refused
// before the cluster is touched.
func TestOSDHeartbeatRefusesRequestsOutOfOrder(t *testing.T) {
	out := t.TempDir()
	c := &fixtureCluster{profile: profile{osd: true, osdReplicas: "3", osdStore: "bluestore"}}
	if err := c.osdHeartbeatRequest(context.Background(), out, []string{"1", "cut", "2"}); wrongRefusal(t, err, "profile does not admit osd-heartbeat") {
		t.Fatal("a cut without the capability was accepted")
	}
	c.profile = profile{osd: true, osdReplicas: "3", osdStore: "bluestore", osdProfile: "replicated-pg-v8", runtime: "container", ipFamily: "4", mappedIPv6: false,
		testRun: "^TestCephOSDHeartbeatClusterNetworkIntegration$", capabilities: "osd-heartbeat"}
	if !c.profile.admits(capOSDHeartbeat) {
		t.Fatal("the direct profile does not admit osd-heartbeat")
	}
	want := []string{"needs the cut", "needs the exit", "invalid OSD heartbeat target", "invalid OSD heartbeat target", "invalid OSD heartbeat action", "invalid OSD heartbeat request"}
	for i, fields := range [][]string{{"1", "exit", "2"}, {"1", "restore", "2"}, {"1", "cut", "x"}, {"1", "cut", "-1"}, {"1", "drop", "2"}, {"1", "cut"}} {
		if err := c.osdHeartbeatRequest(context.Background(), out, fields); wrongRefusal(t, err, want[i]) {
			t.Fatal("request accepted", fields)
		}
	}
	if _, err := os.Stat(filepath.Join(out, osdHeartbeatReceiptFile)); !os.IsNotExist(err) {
		t.Fatal("a refused request wrote a receipt", err)
	}
	if err := c.finishOSDHeartbeat(context.Background()); err != nil {
		t.Fatal("nothing to restore", err)
	}
}
