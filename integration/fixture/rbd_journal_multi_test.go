package main

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// The multi-PG sequences are admitted only under their exact selectors on
// three BlueStore OSDs, each with its own actions; their journal plan names
// the separate pool and its two PGs, four in the three-PG sequences, the
// erasure-coded ones only on the erasure-coded pool, and split-primary and
// third-primary are admitted in no other sequence. The lock-paused sequence
// is the only one that reads PG A's placement alone while held.
func TestRBDJournalMultiPGSelectors(t *testing.T) {
	three := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RBD": "1", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_STORE": "bluestore"}
	one := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RBD": "1"}
	token := strings.Repeat("a1", 16)
	for selector, want := range map[string]struct {
		actions                        []string
		erasure, fenced, third, paused bool
	}{
		"^TestCephRBDJournalMultiPGHoldIntegration$":          {rbdJournalMultiPGHoldActions, false, false, false, false},
		"^TestCephRBDJournalErasureMultiPGHoldIntegration$":   {rbdJournalMultiPGHoldActions, true, false, false, false},
		"^TestCephRBDJournalMultiPGFencedIntegration$":        {rbdJournalMultiPGFencedActions, false, true, false, false},
		"^TestCephRBDJournalErasureMultiPGFencedIntegration$": {rbdJournalMultiPGFencedActions, true, true, false, false},
		"^TestCephRBDJournalMultiPGThreeIntegration$":         {rbdJournalMultiPGThreeActions, false, false, true, false},
		"^TestCephRBDJournalErasureMultiPGThreeIntegration$":  {rbdJournalMultiPGThreeActions, true, false, true, false},
		"^TestCephRBDJournalMultiPGThreeFencedIntegration$":   {rbdJournalMultiPGThreeFencedActions, false, true, true, false},
		"^TestCephRBDJournalMultiPGLockPausedIntegration$":    {rbdJournalMultiPGHoldActions, false, false, false, true},
	} {
		p, err := rbdJournalProfile(t, three, selector)
		if err != nil || !p.rbdJournalMultiPG() || p.rbdJournalMultiPGErasure() != want.erasure || p.rbdJournalErasure() != want.erasure ||
			p.rbdJournalMultiPGFenced() != want.fenced || p.rbdJournalFencedSequence() != want.fenced || p.rbdJournalMultiPGThree() != want.third || p.rbdJournalMultiPGLockPaused() != want.paused ||
			!p.rbdJournalAlignedSequence() || !p.rbdJournalThreeOSD() || !slices.Equal(rbdJournalActionsFor(p), want.actions) ||
			want.third != slices.Contains(rbdJournalActionsFor(p), "third-primary") {
			t.Fatal("multi-PG selector admission differs", selector, err)
		}
		plan := rbdJournalPlanOf(token, p)
		wantPGs := map[bool]int{false: 2, true: 4}[want.third]
		if plan.JournalPool != rbdGroupSecondPoolName(token) || plan.JournalSplitPGs != wantPGs ||
			rbdJournalSplitObjects(plan.JournalSplitPGs) != map[bool]int{false: 2, true: 3}[want.third] {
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
	for _, actions := range [][]string{rbdJournalActions, rbdJournalReplicaHoldActions, rbdJournalErasureFencedHoldActions, rbdJournalPrimaryRestartBeforeDownActions,
		rbdJournalMultiPGHoldActions, rbdJournalMultiPGFencedActions, rbdJournalMultiPGThreeFencedActions} {
		for next := 0; next <= len(actions); next++ {
			for _, action := range []string{"split-primary", "third-primary"} {
				if slices.Contains(actions, action) {
					continue
				}
				if _, _, err := parseRBDJournalRequest(actions, []string{"7", token, action}, token, 6, next); err == nil {
					t.Fatal(action, "admitted in another sequence", next)
				}
			}
		}
	}
	if rbdJournalSplitObjects(2) != 2 || rbdJournalSplitObjects(4) != 3 || rbdJournalSplitObjects(0) != 0 || rbdJournalSplitObjects(3) != 0 {
		t.Fatal("split object counts differ")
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
