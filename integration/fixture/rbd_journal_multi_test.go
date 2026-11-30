package main

import (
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
