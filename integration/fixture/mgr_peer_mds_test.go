package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// mgrPeerMDSSelector is the native test that declares mgr-peer-mds (its
// //scenario:row declaration).
const mgrPeerMDSSelector = "^TestCephMgrMDSPeerResetIntegration$"

func mgrPeerMDSProfile() profile {
	return profile{osd: true, osdStore: "memstore", osdReplicas: "1", osdProfile: "legacy-v6", ipFamily: "4", mappedIPv6: false, mgrCount: "2", runtime: "container",
		rbdBase: false, mdsFresh: false, osdCachePools: false, mgrService: false, testRun: mgrPeerMDSSelector, capabilities: "mgr-daemon-control,mgr-peer-mds"}
}

func TestMgrPeerMDSAdmissionRequiresItsFixtureShape(t *testing.T) {
	selected := mgrPeerMDSProfile()
	if !selected.admits(capMgrPeerMDS) || !selected.admits(capMgrDaemonControl) {
		t.Fatal("the one-OSD two-MGR container profile is not admitted")
	}
	for _, change := range []func(*profile){
		func(p *profile) { p.ipFamily = "6" },
		func(p *profile) { p.connectionMode = "secure" },
		func(p *profile) { p.osdStore = "bluestore" },
	} {
		p := selected
		change(&p)
		if !p.admits(capMgrPeerMDS) {
			t.Fatalf("MGR peer MDS refused on %+v", p)
		}
	}
	for name, change := range map[string]func(*profile){
		"no MGR control": func(p *profile) { p.capabilities = "mgr-peer-mds" },
		"undeclared":     func(p *profile) { p.capabilities = "mgr-daemon-control" },
		"no managers":    func(p *profile) { p.mgrCount = "0" },
		"host runtime":   func(p *profile) { p.runtime = "host" },
		"three OSDs":     func(p *profile) { p.osdReplicas = "3" },
		"pg v8":          func(p *profile) { p.osdProfile = "replicated-pg-v8" },
		"MDS fixture":    func(p *profile) { p.mdsFresh = true },
		"RBD base":       func(p *profile) { p.rbdBase = true },
		"cache pools":    func(p *profile) { p.osdCachePools = true },
		"MGR service":    func(p *profile) { p.mgrService = true },
		"soak":           func(p *profile) { p.osdSoak = "1m" },
		"selector":       func(p *profile) { p.testRun = "^TestCeph.*Integration$" },
		"no OSD":         func(p *profile) { p.osd = false },
	} {
		p := selected
		change(&p)
		if p.admits(capMgrPeerMDS) {
			t.Fatal("MGR peer MDS admitted for", name)
		}
	}
	if selected.cleanupBudget() < 3*time.Minute {
		t.Fatal("MGR peer MDS cleanup budget is shorter than its filesystem removal")
	}
}

func TestMgrPeerMDSControlAnswersAdmissionAndRefusesOtherRuns(t *testing.T) {
	for _, tc := range []struct {
		p    profile
		want bool
	}{{profile{}, false}, {profile{osd: true, mgrCount: "2", runtime: "container", testRun: ".*"}, false}, {mgrPeerMDSProfile(), true}} {
		out := t.TempDir()
		c := &fixtureCluster{profile: tc.p}
		if err := c.controlMgrPeerMDS(context.Background(), out, []string{"3", "admission-label", "admission"}); err != nil {
			t.Fatal(err)
		}
		var answer mgrPeerMDSReceiptData
		raw, err := os.ReadFile(filepath.Join(out, mgrPeerMDSReceipt))
		if err != nil || json.Unmarshal(raw, &answer) != nil || answer.Label != "admission-label" || answer.Capability != "mgr-peer-mds" || answer.Admitted != tc.want {
			t.Fatal("admission answer", err, string(raw), tc.want)
		}
		if c.mgrPeerMDS != nil {
			t.Fatal("admission created an owned scope")
		}
		if tc.want {
			continue
		}
		for _, fields := range [][]string{{"4", "l", "start"}, {"5", "l", "inject", "10"}, {"6", "l", "finish"}} {
			if err := c.controlMgrPeerMDS(context.Background(), out, fields); err == nil {
				t.Fatal("MGR peer MDS action admitted without its capability", fields)
			}
		}
	}
	c := &fixtureCluster{profile: mgrPeerMDSProfile()}
	for _, fields := range [][]string{{"1", "l"}, {"1", "l", "inject"}, {"1", "l", "start", "10"}, {"1", "l", "stop"}, {"1", "l", "inject", "10"}, {"1", "l", "finish"}} {
		if err := c.controlMgrPeerMDS(context.Background(), t.TempDir(), fields); err == nil {
			t.Fatal("MGR peer MDS request admitted", fields)
		}
	}
}

func TestMgrPeerMDSActionsRunInOrderOnce(t *testing.T) {
	if !mgrPeerMDSAdmitted(nil, "start") || mgrPeerMDSAdmitted(nil, "inject") || mgrPeerMDSAdmitted(nil, "finish") {
		t.Fatal("only start is admitted before the scope exists")
	}
	failed := &mgrPeerMDSScope{}
	if mgrPeerMDSAdmitted(failed, "start") || mgrPeerMDSAdmitted(failed, "inject") || !mgrPeerMDSAdmitted(failed, "finish") {
		t.Fatal("a failed start admits only finish")
	}
	started := &mgrPeerMDSScope{started: true}
	if !mgrPeerMDSAdmitted(started, "inject") || !mgrPeerMDSAdmitted(started, "finish") || mgrPeerMDSAdmitted(started, "start") {
		t.Fatal("a started scope admits inject and finish")
	}
	started.receipt.Cleanup.Attempted, started.finished = true, true
	if mgrPeerMDSAdmitted(started, "inject") || mgrPeerMDSAdmitted(started, "finish") {
		t.Fatal("a finished scope admits nothing")
	}
}

// TestMgrHandshakeLogNamesTheMDS: mgr-handshake-log takes an MDS daemon
// besides OSD, MGR and MON, and still refuses another kind. Without its
// capability the receipt reads no log.
func TestMgrHandshakeLogNamesTheMDS(t *testing.T) {
	c := &fixtureCluster{profile: profile{}}
	out := t.TempDir()
	if err := c.mgrHandshakeLog(context.Background(), out, []string{"1", "mds-label", "mds", "a", "10.0.0.5:6800/77"}); err != nil {
		t.Fatal(err)
	}
	var receipt mgrHandshakeLogReceipt
	raw, err := os.ReadFile(filepath.Join(out, "mgr-handshake-log.json"))
	if err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.Daemon != "mds.a" || receipt.Admitted || len(receipt.Endpoints) != 1 || receipt.Endpoints[0] != "v2:10.0.0.5:6800/77" {
		t.Fatal("MDS handshake log receipt", err, string(raw))
	}
	if err := c.mgrHandshakeLog(context.Background(), out, []string{"2", "rgw-label", "rgw", "a", "10.0.0.5:6800/77"}); err == nil {
		t.Fatal("handshake log of an RGW daemon accepted")
	}
}
