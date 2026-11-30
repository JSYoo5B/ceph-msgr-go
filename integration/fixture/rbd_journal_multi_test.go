package main

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// The multi-PG sequences are admitted only under their exact selectors on
// three BlueStore OSDs, each with its own actions; their journal plan names
// the separate pool and its two PGs, the erasure-coded ones only on the
// erasure-coded pool, and split-primary is admitted in no other sequence.
func TestRBDJournalMultiPGSelectors(t *testing.T) {
	three := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RBD": "1", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_STORE": "bluestore"}
	one := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RBD": "1"}
	token := strings.Repeat("a1", 16)
	for selector, want := range map[string]struct {
		actions         []string
		erasure, fenced bool
	}{
		"^TestCephRBDJournalMultiPGHoldIntegration$":          {rbdJournalMultiPGHoldActions, false, false},
		"^TestCephRBDJournalErasureMultiPGHoldIntegration$":   {rbdJournalMultiPGHoldActions, true, false},
		"^TestCephRBDJournalMultiPGFencedIntegration$":        {rbdJournalMultiPGFencedActions, false, true},
		"^TestCephRBDJournalErasureMultiPGFencedIntegration$": {rbdJournalMultiPGFencedActions, true, true},
	} {
		p, err := rbdJournalProfile(t, three, selector)
		if err != nil || !p.rbdJournalMultiPG() || p.rbdJournalMultiPGErasure() != want.erasure || p.rbdJournalErasure() != want.erasure ||
			p.rbdJournalMultiPGFenced() != want.fenced || p.rbdJournalFencedSequence() != want.fenced || !p.rbdJournalAlignedSequence() || !p.rbdJournalThreeOSD() ||
			!slices.Equal(rbdJournalActionsFor(p), want.actions) {
			t.Fatal("multi-PG selector admission differs", selector, err)
		}
		plan := rbdJournalPlanOf(token, p)
		if plan.JournalPool != rbdGroupSecondPoolName(token) || plan.JournalSplitPGs != rbdJournalSplitPGs {
			t.Fatal("multi-PG journal plan differs", selector, plan.JournalPool, plan.JournalSplitPGs)
		}
		if _, err := rbdJournalProfile(t, one, selector); err == nil {
			t.Fatal("multi-PG selector admitted on one OSD", selector)
		}
		for _, action := range want.actions {
			if !rbdJournalFencedAdmin(action) && !rbdJournalHeldAdmin(action) && !strings.Contains(rbdJournalNativePython, "'"+action+"'") {
				t.Fatal("native journal driver does not admit", action)
			}
		}
	}
	// The other held and fenced sequences keep one PG and no split.
	p, err := rbdJournalProfile(t, three, "^TestCephRBDJournalErasureFencedHoldIntegration$")
	if err != nil || p.rbdJournalMultiPG() || rbdJournalPlanOf(token, p).JournalSplitPGs != 0 || slices.Contains(rbdJournalActionsFor(p), "split-primary") {
		t.Fatal("a single-PG sequence selects the multi-PG plan", err)
	}
	for _, actions := range [][]string{rbdJournalActions, rbdJournalReplicaHoldActions, rbdJournalErasureFencedHoldActions, rbdJournalPrimaryRestartBeforeDownActions} {
		for next := 0; next <= len(actions); next++ {
			if _, _, err := parseRBDJournalRequest(actions, []string{"7", token, "split-primary"}, token, 6, next); err == nil {
				t.Fatal("split-primary admitted in another sequence", next)
			}
		}
	}
	if !strings.Contains(rbdJournalNativePython, "def rjenkins(") || !strings.Contains(rbdJournalNativePython, "SPLIT_TRIES = 16") {
		t.Fatal("native journal driver lacks the split")
	}
}

// OSDMap::dump writes primary_temp as alternating bare pgids and OSD
// numbers; the reader matches the pgids and refuses any other shape.
func TestRBDJournalPrimaryTempNames(t *testing.T) {
	var values []json.RawMessage
	if err := json.Unmarshal([]byte(`["4.0",0,"4.1",2]`), &values); err != nil {
		t.Fatal(err)
	}
	for pgid, want := range map[string]bool{"4.0": true, "4.1": true, "4.2": false, "0": false} {
		if got, err := rbdJournalPrimaryTempNames(values, pgid); err != nil || got != want {
			t.Fatal("primary_temp lookup differs", pgid, got, err)
		}
	}
	if got, err := rbdJournalPrimaryTempNames(nil, "4.0"); err != nil || got {
		t.Fatal("empty primary_temp differs", got, err)
	}
	for _, bad := range []string{`["4.0"]`, `[{"pgid":"4.0","osd":0}]`, `[0,"4.0"]`} {
		if err := json.Unmarshal([]byte(bad), &values); err != nil {
			t.Fatal(err)
		}
		if _, err := rbdJournalPrimaryTempNames(values, "4.0"); err == nil {
			t.Fatal("primary_temp shape accepted", bad)
		}
	}
}
