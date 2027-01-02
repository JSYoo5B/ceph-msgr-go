package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// A bracketed primary PG-history snapshot (primaryPGHistory) is attributed
// only when the placement observed before the PG `log` command equals the
// one observed after it, epoch included. Right after the cluster's OSDs or
// PGs change, the map keeps advancing for a while although the observed PG
// stays where it is: every PG that starts a new interval peers, and its
// primary cannot go active until the monitor has recorded an up_thru at
// least as new as that interval (PeeringState::build_prior, GetMissing and
// WaitUpThru, src/osd/PeeringState.cc:1482-1493, 8094-8126 and 8184-8191
// at v20.2.4). The OSD asks for it with MOSDAlive (OSD::queue_want_up_thru
// and send_alive, src/osd/OSD.cc:7191-7221), and the monitor proposes a new
// map for each request it has not already granted
// (OSDMonitor::preprocess_alive, prepare_alive and update_up_thru,
// src/mon/OSDMonitor.cc:3863-3920 and 4167-4178). The PGs that lost or regained a member do not all peer at
// once (a PG cannot peer while a frozen member is still up), so the epoch
// may advance after the observed PG has served its last request.
//
// settledPGHistory is primaryPGHistory for such an observation. A capture
// whose brackets differ in the epoch alone is ordinary map advancement: it
// is retained as a rejection, and after a bounded stability barrier on the
// object's placement a new capture is taken and judged on its own brackets
// exactly as primaryPGHistory judges one. Any other failure, a bracket that
// differs in anything but the epoch (placement instability), a placement
// that moves during the barrier, or a barrier or capture budget that runs
// out fails the test with every rejected capture retained. A replacement
// establishes the same as any snapshot: presence on that primary at its own
// epoch, never absence, and never anything about the rejected capture.

// pgHistoryBracketFailure is the oracle's failure for differing brackets
// (tools/osd_pg_history_oracle.py, snapshot).
const pgHistoryBracketFailure = "placement or epoch changed between the before and after brackets"

const (
	// pgHistoryCaptures bounds the captures of one settled observation.
	pgHistoryCaptures = 4
	// pgHistorySettleBudget bounds each stability barrier; placement reads
	// are pgHistorySettleInterval apart.
	pgHistorySettleBudget   = 60 * time.Second
	pgHistorySettleInterval = time.Second
)

// pgHistoryRejection retains one bracketed capture refused before it could
// be attributed: the oracle's failures, the bracket fields that differ, both
// complete brackets, the asked OSD and PG, the command's code, the reply's
// size, digest and complete bytes, its parsed bounds when it parsed, and the
// exact identities the capture asked for. Recapture says whether a later
// capture was taken in its place.
type pgHistoryRejection struct {
	Failures   []string         `json:"failures"`
	Changed    []string         `json:"changed_bracket_fields"`
	Before     osdFixtureOracle `json:"before"`
	After      osdFixtureOracle `json:"after"`
	OSD        int32            `json:"osd"`
	PGID       string           `json:"pgid"`
	Code       int              `json:"code"`
	Bytes      int              `json:"bytes"`
	SHA256     string           `json:"sha256"`
	Raw        string           `json:"raw"`
	Head       string           `json:"head"`
	Tail       string           `json:"tail"`
	LogEntries int              `json:"log_entries"`
	Targets    []string         `json:"targets"`
	Recapture  bool             `json:"recaptured"`
}

// pgHistoryRecaptures is the part of a receipt that retains the PG-history
// captures a settled observation rejected, in order.
type pgHistoryRecaptures struct {
	RejectedHistory []pgHistoryRejection `json:"rejected_pg_history,omitempty"`
}

// changedBracketFields names, by their receipt keys, the fields of two
// placement observations that differ.
func changedBracketFields(before, after osdFixtureOracle) []string {
	var changed []string
	a, b := reflect.ValueOf(before), reflect.ValueOf(after)
	for i := range a.NumField() {
		if !reflect.DeepEqual(a.Field(i).Interface(), b.Field(i).Interface()) {
			changed = append(changed, strings.Split(a.Type().Field(i).Tag.Get("json"), ",")[0])
		}
	}
	return changed
}

func newPGHistoryRejection(s pgHistorySnapshot, targets []pgHistoryTarget) pgHistoryRejection {
	r := pgHistoryRejection{Failures: slices.Clone(s.Failures), Changed: changedBracketFields(s.Before, s.After), Before: s.Before, After: s.After,
		OSD: s.OSD, PGID: s.PGID, Code: s.Code, Bytes: s.Bytes, SHA256: s.SHA256, Raw: s.Raw, Head: s.Head, Tail: s.Tail, LogEntries: s.LogEntries}
	for _, target := range targets {
		r.Targets = append(r.Targets, target.String())
	}
	return r
}

// pgHistoryEpochOnly says whether a capture was refused only because the map
// epoch advanced between its brackets: the native command answered, the
// reply parsed as one complete log of the bracketed primary, and the
// brackets differ in nothing but a newer epoch.
func pgHistoryEpochOnly(s pgHistorySnapshot) error {
	changed := changedBracketFields(s.Before, s.After)
	switch {
	case !slices.Equal(s.Failures, []string{pgHistoryBracketFailure}):
		return fmt.Errorf("the capture failed for more than its brackets: %q", s.Failures)
	case s.Code != 0 || s.Head == "" || s.SHA256 == "":
		return fmt.Errorf("the capture has no complete reply: code %d head %q", s.Code, s.Head)
	case s.OSD != s.Before.PrimaryID || s.OSD != s.Before.ID || s.PGID != s.Before.PGID:
		return fmt.Errorf("the capture asked osd.%d for pg %s, not its bracketed primary osd.%d of pg %s", s.OSD, s.PGID, s.Before.PrimaryID, s.Before.PGID)
	case !slices.Equal(changed, []string{"epoch"}) || s.After.Epoch <= s.Before.Epoch:
		return fmt.Errorf("the placement changed between the brackets: %v (epoch %d to %d)", changed, s.Before.Epoch, s.After.Epoch)
	}
	return nil
}

// pgHistoryPlacementSettled judges one round of the stability barrier after
// a capture rejected for its epoch alone: now is the placement read last
// and previous the one read an interval before it. The barrier ends when two
// consecutive reads are identical at an epoch no older than the rejected
// capture's after bracket. A read whose placement, epoch aside, differs from
// the rejected brackets is placement instability, not map advancement, and
// fails the observation.
func pgHistoryPlacementSettled(rejected pgHistorySnapshot, previous *osdFixtureOracle, now osdFixtureOracle) (bool, error) {
	if !samePlacement(now, rejected.Before) {
		return false, fmt.Errorf("the placement moved after the rejected capture: %v changed from %+v to %+v", changedBracketFields(rejected.Before, now), rejected.Before, now)
	}
	if now.Epoch < rejected.After.Epoch {
		return false, fmt.Errorf("the placement read at epoch %d is older than the rejected capture's epoch %d", now.Epoch, rejected.After.Epoch)
	}
	return previous != nil && reflect.DeepEqual(*previous, now), nil
}

// logPGHistoryRejection writes the complete rejected capture to the test log
// at the moment it is refused, before any later control or teardown can
// replace the oracle's latest receipt.
func logPGHistoryRejection(t *testing.T, label string, r pgHistoryRejection) {
	t.Helper()
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal("encode the rejected PG-history capture:", err)
	}
	t.Logf("%s: osd.%d pg %s, %v changed (epoch %d to %d), code %d, %d bytes sha256 %s, head %s: %s",
		label, r.OSD, r.PGID, r.Changed, r.Before.Epoch, r.After.Epoch, r.Code, r.Bytes, r.SHA256, r.Head, raw)
}

// settledPGHistory takes a bracketed primary snapshot like primaryPGHistory
// and, for a capture refused only because the epoch advanced, retains it in
// rejected (when not nil) and in the test log, waits for the object's
// placement to settle and captures again, at most pgHistoryCaptures times.
// The returned snapshot passed every check of primaryPGHistory on its own
// brackets.
func settledPGHistory(t *testing.T, ctx context.Context, slot int, object string, targets []pgHistoryTarget, rejected *[]pgHistoryRejection) pgHistorySnapshot {
	t.Helper()
	var kept []pgHistoryRejection
	retain := func(r pgHistoryRejection) {
		kept = append(kept, r)
		if rejected != nil {
			*rejected = append(*rejected, r)
		}
	}
	for capture := 1; ; capture++ {
		s := readPGHistory(t, ctx, slot, object, targets)
		if s.Complete && len(s.Failures) == 0 {
			if len(kept) != 0 {
				t.Logf("PG-history capture %d replaces %d rejected capture(s) on its own brackets at epoch %d", capture, len(kept), s.Before.Epoch)
			}
			return checkPGHistory(t, s, targets)
		}
		r := newPGHistoryRejection(s, targets)
		cause := pgHistoryEpochOnly(s)
		r.Recapture = cause == nil && capture < pgHistoryCaptures
		retain(r)
		logPGHistoryRejection(t, fmt.Sprintf("rejected PG-history capture %d", capture), r)
		if cause != nil {
			t.Fatalf("primary PG-history snapshot is incomplete: %q (code %d, %d bytes): %v", s.Failures, s.Code, s.Bytes, cause)
		}
		if !r.Recapture {
			t.Fatalf("primary PG-history snapshot is incomplete after %d captures, each refused because the epoch advanced between its brackets", capture)
		}
		settlePGPlacement(t, ctx, slot, object, s)
	}
}

// settlePGPlacement is the stability barrier between a capture rejected for
// its epoch alone and the next one (pgHistoryPlacementSettled), bounded by
// pgHistorySettleBudget.
func settlePGPlacement(t *testing.T, ctx context.Context, slot int, object string, rejected pgHistorySnapshot) osdFixtureOracle {
	t.Helper()
	deadline := time.Now().Add(pgHistorySettleBudget)
	var previous *osdFixtureOracle
	for {
		now := poolPlace(t, ctx, slot, object, rejected.Before.Namespace)
		settled, err := pgHistoryPlacementSettled(rejected, previous, now)
		if err != nil {
			t.Fatal(err)
		}
		if settled {
			t.Logf("placement of %s settled at epoch %d after the rejected capture at epochs %d to %d", object, now.Epoch, rejected.Before.Epoch, rejected.After.Epoch)
			return now
		}
		if !pollAgainOrFail(t, ctx, deadline, pgHistorySettleInterval, "placement stability") {
			t.Fatalf("the placement of %s did not settle within %s after the rejected capture: last %+v", object, pgHistorySettleBudget, now)
		}
		previous = &now
	}
}

func TestChangedBracketFields(t *testing.T) {
	before := osdFixtureOracle{Up: []int32{0, 3, crushItemNone, 1}, Acting: []int32{0, 3, crushItemNone, 1}, ID: 0, PrimaryID: 0, Epoch: 129, PGID: "4.3", Address: "v2:192.0.2.10:6800/1"}
	if got := changedBracketFields(before, before); len(got) != 0 {
		t.Fatal("identical brackets differ in", got)
	}
	after := before
	after.Epoch, after.Acting = 131, []int32{0, 3, 2, 1}
	if got := changedBracketFields(before, after); !slices.Equal(got, []string{"acting", "epoch"}) {
		t.Fatal("changed fields", got)
	}
}

// pgHistoryRejectedSample is a capture the oracle refused because the epoch
// advanced from 129 to 131 between its brackets, with a parsed reply.
func pgHistoryRejectedSample() pgHistorySnapshot {
	before := osdFixtureOracle{Up: []int32{0, 3, crushItemNone, 1}, Acting: []int32{0, 3, crushItemNone, 1}, Replicas: 4, Pool: 4, PoolType: 3, Name: "dst",
		ID: 0, PrimaryID: 0, Shard: 0, Epoch: 129, PGID: "4.3", RawPGID: "4.d928728e", Address: "v2:192.0.2.10:6800/1"}
	after := before
	after.Epoch = 131
	return pgHistorySnapshot{Failures: []string{pgHistoryBracketFailure}, Code: 0, Bytes: 3326, SHA256: strings.Repeat("ab", 32), Head: "129'6", Tail: "0'0", LogEntries: 6,
		Before: before, After: after, OSD: 0, PGID: "4.3", PrimaryOnly: true}
}

func TestPGHistoryEpochOnly(t *testing.T) {
	if err := pgHistoryEpochOnly(pgHistoryRejectedSample()); err != nil {
		t.Fatal("an epoch-only rejection was refused:", err)
	}
	for _, c := range []struct {
		name   string
		mutate func(*pgHistorySnapshot)
	}{
		{name: "another failure besides the brackets", mutate: func(s *pgHistorySnapshot) {
			s.Failures = append(s.Failures, "the last log entry is not head; the log array is incomplete")
		}},
		{name: "a parse failure alone", mutate: func(s *pgHistorySnapshot) { s.Failures = []string{"native output is not a pg_log_t dump"} }},
		{name: "a refused command", mutate: func(s *pgHistorySnapshot) { s.Code = -11 }},
		{name: "a reply that did not parse", mutate: func(s *pgHistorySnapshot) { s.Head = "" }},
		{name: "a primary that moved", mutate: func(s *pgHistorySnapshot) {
			s.After.ID, s.After.PrimaryID, s.After.Acting = 3, 3, []int32{crushItemNone, 3, crushItemNone, 1}
		}},
		{name: "an acting set that changed", mutate: func(s *pgHistorySnapshot) { s.After.Acting = []int32{0, 3, 2, 1} }},
		{name: "a pg_temp that appeared", mutate: func(s *pgHistorySnapshot) { s.After.PGTemp = true }},
		{name: "a restarted primary", mutate: func(s *pgHistorySnapshot) { s.After.Address = "v2:192.0.2.10:6802/7" }},
		{name: "an older after bracket", mutate: func(s *pgHistorySnapshot) { s.After.Epoch = 128 }},
		{name: "identical brackets", mutate: func(s *pgHistorySnapshot) { s.After.Epoch = s.Before.Epoch }},
		{name: "a reply from another OSD", mutate: func(s *pgHistorySnapshot) { s.OSD = 3 }},
	} {
		s := pgHistoryRejectedSample()
		c.mutate(&s)
		if err := pgHistoryEpochOnly(s); err == nil {
			t.Errorf("%s was taken for an epoch-only rejection", c.name)
		}
	}
}

func TestPGHistoryPlacementSettled(t *testing.T) {
	rejected := pgHistoryRejectedSample()
	at := func(epoch uint32) osdFixtureOracle {
		p := rejected.Before
		p.Epoch = epoch
		return p
	}
	first := at(131)
	if settled, err := pgHistoryPlacementSettled(rejected, nil, first); settled || err != nil {
		t.Fatal("one read settled the barrier", settled, err)
	}
	if settled, err := pgHistoryPlacementSettled(rejected, &first, at(132)); settled || err != nil {
		t.Fatal("an advancing epoch settled the barrier", settled, err)
	}
	if settled, err := pgHistoryPlacementSettled(rejected, &first, at(131)); !settled || err != nil {
		t.Fatal("two identical reads did not settle the barrier", settled, err)
	}
	stale := at(130)
	if _, err := pgHistoryPlacementSettled(rejected, &stale, at(130)); err == nil {
		t.Fatal("a read older than the rejected capture settled the barrier")
	}
	moved := at(132)
	moved.ID, moved.PrimaryID, moved.Shard, moved.Acting = 3, 3, 1, []int32{crushItemNone, 3, crushItemNone, 1}
	if _, err := pgHistoryPlacementSettled(rejected, &moved, moved); err == nil {
		t.Fatal("a moved primary settled the barrier")
	}
	temp := at(132)
	temp.PGTemp = true
	if _, err := pgHistoryPlacementSettled(rejected, &temp, temp); err == nil {
		t.Fatal("a placement with a new pg_temp settled the barrier")
	}
}

func TestPGHistoryRejectionRetainsTheCapture(t *testing.T) {
	s := pgHistoryRejectedSample()
	s.Raw = "eyJwZ19sb2dfdCI6e319"
	targets := []pgHistoryTarget{{Type: "client", Num: 8478, Inc: 33, TID: 3}, {Type: "client", Num: 8478, Inc: 35, TID: 4}}
	r := newPGHistoryRejection(s, targets)
	if !slices.Equal(r.Changed, []string{"epoch"}) || r.Before.Epoch != 129 || r.After.Epoch != 131 || r.OSD != 0 || r.PGID != "4.3" || r.Raw != s.Raw ||
		r.SHA256 != s.SHA256 || r.Bytes != 3326 || r.Head != "129'6" || !slices.Equal(r.Targets, []string{"client.8478.33:3", "client.8478.35:4"}) ||
		!slices.Equal(r.Failures, []string{pgHistoryBracketFailure}) {
		t.Fatalf("rejection differs from its capture: %+v", r)
	}
	var receipt pgHistoryRecaptures
	receipt.RejectedHistory = append(receipt.RejectedHistory, r)
	raw, err := json.Marshal(receipt)
	if err != nil || !strings.Contains(string(raw), `"rejected_pg_history":[{"failures":["`+pgHistoryBracketFailure+`"],"changed_bracket_fields":["epoch"]`) {
		t.Fatalf("receipt encoding differs: %s %v", raw, err)
	}
	if raw, _ := json.Marshal(pgHistoryRecaptures{}); string(raw) != "{}" {
		t.Fatalf("an observation without rejections adds receipt fields: %s", raw)
	}
}
