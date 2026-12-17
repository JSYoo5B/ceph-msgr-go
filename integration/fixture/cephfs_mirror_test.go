package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

// cephFSMirrorSelector is the native test that declares cephfs-mirror
// (its //scenario:row declaration).
const cephFSMirrorSelector = "^TestCephCephFSMirrorPathRecoveryIntegration$"

func cephFSMirrorProfile() profile {
	return profile{osd: true, osdStore: "bluestore", osdReplicas: "1", osdProfile: "legacy-v6", ipFamily: "4", mappedIPv6: false, rbdBase: false, mdsFresh: false,
		osdCachePools: false, mgrService: false, testRun: cephFSMirrorSelector, capabilities: "cephfs-mirror"}
}

func TestCephFSMirrorAdmissionRequiresItsFixtureShape(t *testing.T) {
	selected := cephFSMirrorProfile()
	if !selected.admits(capCephFSMirror) {
		t.Fatal("the closed single-BlueStore IPv4 profile is not admitted")
	}
	for name, change := range map[string]func(*profile){
		"memstore":        func(p *profile) { p.osdStore = "memstore" },
		"three OSDs":      func(p *profile) { p.osdReplicas = "3" },
		"pg v8":           func(p *profile) { p.osdProfile = "replicated-pg-v8" },
		"IPv6":            func(p *profile) { p.ipFamily = "6" },
		"RBD base":        func(p *profile) { p.rbdBase = true },
		"MDS":             func(p *profile) { p.mdsFresh = true },
		"soak":            func(p *profile) { p.osdSoak = "1m" },
		"selector":        func(p *profile) { p.testRun = "^TestCeph.*Integration$" },
		"undeclared":      func(p *profile) { p.capabilities = "" },
		"with RBD mirror": func(p *profile) { p.capabilities = "cephfs-mirror,rbd-mirror" },
		"no OSD":          func(p *profile) { p.osd = false },
	} {
		p := selected
		change(&p)
		if p.admits(capCephFSMirror) {
			t.Fatal("CephFS mirror admitted for", name)
		}
	}
	if selected.cleanupBudget() < 4*time.Minute {
		t.Fatal("CephFS mirror cleanup budget is shorter than its owned teardown")
	}
}

func TestCephFSMirrorControlAnswersAdmissionAndRefusesOtherRuns(t *testing.T) {
	for _, tc := range []struct {
		p    profile
		want bool
	}{{profile{}, false}, {profile{osd: true, osdStore: "bluestore", osdReplicas: "1", osdProfile: "legacy-v6", ipFamily: "4", testRun: ".*"}, false}, {cephFSMirrorProfile(), true}} {
		out := t.TempDir()
		c := &fixtureCluster{profile: tc.p}
		if err := c.controlCephFSMirror(context.Background(), out, []string{"3", "admission"}); err != nil {
			t.Fatal(err)
		}
		var answer struct {
			Capability string `json:"capability"`
			Admitted   bool   `json:"admitted"`
		}
		raw, err := os.ReadFile(filepath.Join(out, cephFSMirrorAdmission))
		if err != nil || json.Unmarshal(raw, &answer) != nil || answer.Capability != "cephfs-mirror" || answer.Admitted != tc.want {
			t.Fatal("admission answer", err, string(raw), tc.want)
		}
		if c.cephFSMirror != nil {
			t.Fatal("admission created an owned scope")
		}
		if tc.want {
			continue
		}
		for _, action := range []string{"start", "finish"} {
			if err := c.controlCephFSMirror(context.Background(), out, []string{"4", action}); err == nil {
				t.Fatal("nonexclusive CephFS mirror action admitted", action)
			}
			if c.cephFSMirror != nil {
				t.Fatal("refused request created an owned scope")
			}
		}
	}
}

func TestCephFSMirrorControlEnforcesPhaseOrder(t *testing.T) {
	scope := func(phase, failure string) *cephFSMirrorScope {
		return &cephFSMirrorScope{receipt: cephFSMirrorFixtureReceipt{Phase: phase, Error: failure}}
	}
	cleaned := scope("cut", "")
	cleaned.receipt.Cleanup.Attempted = true
	finished := scope("restore", "")
	finished.finished = true
	for _, tc := range []struct {
		scope  *cephFSMirrorScope
		action string
	}{
		{nil, "cut"},
		{nil, "restore"},
		{nil, "finish"},
		{nil, "replay"},
		{scope("start", ""), "start"},
		{scope("start", ""), "restore"},
		{scope("start", "cut: failed"), "restore"},
		{scope("start", "start: failed"), "cut"},
		{scope("cut", ""), "cut"},
		{scope("restore", ""), "restore"},
		{cleaned, "restore"},
		{finished, "finish"},
	} {
		if cephFSMirrorAdmitted(tc.scope, tc.action) {
			t.Fatalf("action %s admitted after %+v", tc.action, tc.scope)
		}
		out := t.TempDir()
		c := &fixtureCluster{profile: cephFSMirrorProfile(), cephFSMirror: tc.scope}
		if err := c.controlCephFSMirror(context.Background(), out, []string{"7", tc.action}); err == nil {
			t.Fatalf("control served %s after %+v", tc.action, tc.scope)
		}
		if _, err := os.Stat(filepath.Join(out, cephFSMirrorReceipt)); err == nil {
			t.Fatal("refused action wrote a receipt")
		}
	}
	for _, tc := range []struct {
		scope  *cephFSMirrorScope
		action string
	}{
		{nil, "start"},
		{scope("start", ""), "cut"},
		{scope("cut", ""), "restore"},
		{scope("start", "cut: failed"), "finish"},
		{scope("restore", ""), "finish"},
	} {
		if !cephFSMirrorAdmitted(tc.scope, tc.action) {
			t.Fatalf("action %s refused after %+v", tc.action, tc.scope)
		}
	}
}

func TestCephFSMirrorListingAndStatusProjection(t *testing.T) {
	present, err := parseCephFSMirrorListing([]byte(`{"present": true, "id": 5, "metadata": {"primary_snap_id": "3"}, "files": [{"name": "checkpoint.txt", "size": 3, "sha256": "aa"}]}`))
	if err != nil || !present.Present || present.ID != 5 || present.Metadata["primary_snap_id"] != "3" || len(present.Files) != 1 {
		t.Fatal("present listing", err, present)
	}
	if absent, err := parseCephFSMirrorListing([]byte(`{"present": false}`)); err != nil || absent.Present {
		t.Fatal("absent listing", err, absent)
	}
	for _, raw := range []string{`{"present": true, "files": [{"name": "x"}]}`, `{"present": true, "id": 5}`, `{"present": false, "id": 5}`,
		`{"present": false, "files": [{"name": "x"}]}`, `not json`} {
		if _, err := parseCephFSMirrorListing([]byte(raw)); err == nil {
			t.Fatal("malformed listing admitted", raw)
		}
	}
	status := projectCephFSMirrorStatus(cephfsmirror.DirectoryStatus{Ready: true, State: "syncing", PeerID: "p", InstanceID: "9", SnapshotsSynced: 1,
		CurrentSnapshot: &cephfsmirror.Snapshot{ID: 4, Name: "c2"}, LastSyncedSnapshot: &cephfsmirror.Snapshot{ID: 3, Name: "c1"}}, errors.New("partial"), 1.5)
	if !status.Ready || status.State != "syncing" || status.Current == nil || *status.Current != (cephFSMirrorSnap{4, "c2"}) || status.LastSynced == nil ||
		*status.LastSynced != (cephFSMirrorSnap{3, "c1"}) || status.SnapsSynced != 1 || status.Error != "partial" || status.At != 1.5 {
		t.Fatalf("status projection: %+v", status)
	}
	if empty := projectCephFSMirrorStatus(cephfsmirror.DirectoryStatus{}, nil, 0); empty.Current != nil || empty.LastSynced != nil || empty.Error != "" {
		t.Fatalf("empty status projection: %+v", empty)
	}
}

func TestCephFSMirrorBlocklistSelectsThePeerAddress(t *testing.T) {
	raw := []byte(`[{"addr":"172.18.0.11:0/3445718237","until":"2026-12-03T00:17:09.000000+0000"},{"addr":"172.18.0.4:0/12","until":"x"},{"addr":"172.18.0.110:0/9","until":"x"}]`)
	found, err := parseCephFSMirrorBlocklist(raw, netip.MustParseAddr("172.18.0.11"))
	if err != nil || len(found) != 1 || found[0] != "172.18.0.11:0/3445718237" {
		t.Fatal("blocklist selection", err, found)
	}
	if none, err := parseCephFSMirrorBlocklist([]byte(`[]`), netip.MustParseAddr("172.18.0.11")); err != nil || none == nil || len(none) != 0 {
		t.Fatal("empty blocklist", err, none)
	}
	// The native output: the address entries, then the range entries.
	native := []byte("\n[{\"addr\":\"172.18.0.11:0/1629402019\",\"until\":\"x\"},{\"addr\":\"172.18.0.6:0/3544663521\",\"until\":\"x\"}][]")
	if found, err := parseCephFSMirrorBlocklist(native, netip.MustParseAddr("172.18.0.11")); err != nil || len(found) != 1 || found[0] != "172.18.0.11:0/1629402019" {
		t.Fatal("native blocklist output", err, found)
	}
	for _, raw := range []string{`{"addr": 1}`, ``, `[][][]`, `[] x`} {
		if _, err := parseCephFSMirrorBlocklist([]byte(raw), netip.MustParseAddr("172.18.0.11")); err == nil {
			t.Fatal("malformed blocklist admitted", raw)
		}
	}
}
