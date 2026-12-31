package main

import (
	"context"
	"encoding/json"
	"errors"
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

// Quincy drops an override that names the PG's own primary, because it has no command
// that removes one. The later releases remove it by the PG alone.
func TestRBDJournalClearPrimaryTemp(t *testing.T) {
	refused := errors.New("refused")
	for name, c := range map[string]struct {
		release uint8
		placed  string
		fail    string
		want    []string
		ok      bool
	}{
		"Reef":                {release: 18, want: []string{"osd rm-primary-temp 4.1"}, ok: true},
		"Tentacle refuses":    {release: 20, fail: "osd rm-primary-temp 4.1", want: []string{"osd rm-primary-temp 4.1"}},
		"Quincy":              {release: 17, placed: `{"pgid":"4.1","up":[2,0,1],"acting":[2,0,1]}`, want: []string{"pg map 4.1 --format json", "osd primary-temp 4.1 2"}, ok: true},
		"osd.0 leads":         {release: 17, placed: `{"pgid":"4.1","up":[0,2,1]}`, want: []string{"pg map 4.1 --format json", "osd primary-temp 4.1 0"}, ok: true},
		"first shard missing": {release: 17, placed: `{"pgid":"4.1","up":[2147483647,1,0]}`, want: []string{"pg map 4.1 --format json", "osd primary-temp 4.1 1"}, ok: true},
		"no OSD up":           {release: 17, placed: `{"pgid":"4.1","up":[2147483647,-1]}`, want: []string{"pg map 4.1 --format json"}},
		"another PG":          {release: 17, placed: `{"pgid":"4.0","up":[2,0,1]}`, want: []string{"pg map 4.1 --format json"}},
		"no placement":        {release: 17, placed: `[]`, want: []string{"pg map 4.1 --format json"}},
		"map refused":         {release: 17, fail: "pg map 4.1 --format json", want: []string{"pg map 4.1 --format json"}},
		"override refused": {release: 17, placed: `{"pgid":"4.1","up":[2,0,1]}`, fail: "osd primary-temp 4.1 2",
			want: []string{"pg map 4.1 --format json", "osd primary-temp 4.1 2"}},
	} {
		var sent []string
		err := rbdJournalClearPrimaryTemp(t.Context(), c.release, "4.1", func(_ context.Context, args ...string) ([]byte, error) {
			line := strings.Join(args, " ")
			sent = append(sent, line)
			if line == c.fail {
				return nil, refused
			}
			return []byte(c.placed), nil
		})
		if (err == nil) != c.ok || c.fail != "" && !errors.Is(err, refused) || !slices.Equal(sent, c.want) {
			t.Errorf("%s: sent %q, %v", name, sent, err)
		}
	}
}
