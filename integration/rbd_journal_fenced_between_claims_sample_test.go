package integration_test

import (
	"slices"
	"strings"
	"testing"
)

// rbdJournalFencedBetweenSample is a consistent record of one fenced-between
// run, built from the fenced pending sample: entry 0 (transaction 10) is held
// at P (osd.0) for the paused osd.2 when the fence comes and is answered 0
// after the resume; entry 1 is sent after the fence as transaction 13 and
// refused with -108 while the member is still paused; entry 2 does not
// exist. Journal object 1 stays as the locked image left it, and native
// librbd's replay applies entry 0 alone.
func rbdJournalFencedBetweenSample(erasure, override bool) *rbdJournalLostAppendRecord {
	n := func(v int) *int { return &v }
	r := rbdJournalFencedPendingSample(erasure, override)
	h, p, f := r.Held, r.Held.Pending, r.Held.Fenced
	h.Mode = rbdJournalVariantFencedBetween
	if erasure {
		h.Mode = "erasure-" + h.Mode
	}
	_, order := rbdJournalHeldPlan(h.Mode)
	r.Order = slices.Clone(order)
	p.Calls = p.Calls[:2]
	probe := &p.Calls[rbdJournalFencedBetweenEntry]
	probe.Hold, probe.NamedEpoch = rbdJournalHoldFenced, 30
	o := probe.Outcome
	o.Class, o.Error, o.ReplyCode, o.ReplyTransaction, o.OperationCode, o.RecordedUTC = "refused", "ceph: OSD result code -108", rbdOSDBlocklisted, 13, nil, "2026-11-23T13:33:51Z"
	o.Submission.Transaction, o.Submission.MapEpoch, o.ReplyMapEpoch = 13, 30, 31
	f.Refusal.Label, f.Refusal.Submission = probe.Label, o.Submission
	only := func(ops []nativeRBDJournalHeldOp) []nativeRBDJournalHeldOp {
		return slices.DeleteFunc(slices.Clone(ops), func(op nativeRBDJournalHeldOp) bool { return op.Transaction != 10 })
	}
	h.Held.Ops, f.Fence.Ops = only(h.Held.Ops), only(f.Fence.Ops)
	r.Gate.LargeWrites = 2
	locked := r.Views["observe-locked"]
	for _, name := range []string{"observe-fenced", "replay"} {
		v := r.Views[name]
		for i := 1; i < 3; i++ {
			v.ObjectSizes[i], v.ObjectSHA256[i] = locked.ObjectSizes[i], locked.ObjectSHA256[i]
		}
	}
	replay := r.Views["replay"]
	r.ExpectedCommitAfter = []rbdJournalPosition{{0, 2, 0}, {3, 1, 3}, {2, 1, 2}, {1, 1, 1}}
	replay.ImageCommit = slices.Clone(r.ExpectedCommitAfter)
	replay.LastTag = rbdJournalLostAppendTag{3, true, 2, 0}
	replay.InspectTotal, replay.InspectOwned = n(3), []rbdJournalLostAppendEvent{rbdJournalEntryEvent(p.Calls[0].Entry)}
	return r
}

// TestRBDJournalFencedBetweenClaims feeds the fenced-between claims
// contradictory records: each consistent sample passes at every stage, and
// each change fails at the stage named and not before it.
func TestRBDJournalFencedBetweenClaims(t *testing.T) {
	type sample struct{ erasure, override bool }
	judge := func(r *rbdJournalLostAppendRecord, full []string, stage string) []string {
		_, order := rbdJournalHeldPlan(r.Held.Mode)
		r.Order = slices.Clone(full[:min(len(full), slices.Index(order, stage)+1)])
		return rbdJournalLostAppendClaims(r, stage)
	}
	stages := rbdJournalFencedPendingHoldStages
	for _, s := range []sample{{false, false}, {true, false}, {true, true}} {
		for _, stage := range stages {
			r := rbdJournalFencedBetweenSample(s.erasure, s.override)
			if problems := judge(r, r.Order, stage); len(problems) != 0 {
				t.Fatalf("consistent fenced-between record %+v refused at %s: %v", s, stage, problems)
			}
		}
	}
	type rec = rbdJournalLostAppendRecord
	f := func(r *rec) *rbdJournalFenced { return r.Held.Fenced }
	probe := func(r *rec) *rbdJournalLostAppendOutcome {
		return r.Held.Pending.Calls[rbdJournalFencedBetweenEntry].Outcome
	}
	fenced := func(r *rec) *rbdJournalLostAppendView { return r.Views["observe-fenced"] }
	cases := map[string]struct {
		erasure bool
		stage   string
		change  func(*rec)
	}{
		// What was held before the fence: entry 0 alone.
		"entry 1 sent before the fence": {false, "observe-held", func(r *rec) {
			op := r.Held.Held.Ops[0]
			op.Transaction, op.Description = 11, strings.Replace(op.Description, "journal_data.3.ab.0", "journal_data.3.ab.1", 1)
			r.Held.Held.Ops = append(r.Held.Held.Ops, op)
		}},
		"entry 0 not held":            {false, "observe-held", func(r *rec) { r.Held.Held.Ops = nil }},
		"erasure entry 0 not applied": {true, "observe-held", func(r *rec) { r.Held.Held.Ops[0].Events = r.Held.Held.Ops[0].Events[:8] }},
		// The fence and entry 1, its probe.
		"probe is a stat":               {false, "refusal_recorded", func(r *rec) { f(r).Refusal.Label = "stat_fenced" }},
		"entry 1 applied":               {false, "refusal_recorded", func(r *rec) { f(r).Refusal.Class, f(r).Refusal.Code, f(r).Refusal.ErrorCode = "applied", 0, 0 }},
		"entry 1 answered from before":  {false, "refusal_recorded", func(r *rec) { f(r).Refusal.ReplyMapEpoch = 30 }},
		"entry 0 answered at the fence": {false, "refusal_recorded", func(r *rec) { f(r).PendingAfterRefusal = false }},
		"entry 0 gone at the fence":     {true, "refusal_recorded", func(r *rec) { f(r).Fence.Ops = nil }},
		"entry 1 is the held op": {false, "refusal_recorded", func(r *rec) {
			f(r).Refusal.Submission.Transaction, f(r).Refusal.ReplyTransaction = 10, 10
		}},
		// What each caller was told and the native observation after it.
		"entry 1 unknown": {false, "observe-fenced", func(r *rec) {
			o := probe(r)
			o.Class, o.UnknownOutcome, o.ReplyTransaction, o.ReplyCode = "uncertain", true, 0, 0
		}},
		"entry 1 answered 0":               {false, "observe-fenced", func(r *rec) { o := probe(r); o.Class, o.ReplyCode = "applied", 0 }},
		"entry 1 not the fence's probe":    {false, "observe-fenced", func(r *rec) { probe(r).Submission.Transaction = 14 }},
		"entry 1 invoked twice":            {false, "observe-fenced", func(r *rec) { probe(r).CallerInvocations = 2 }},
		"entry 1 refused after the resume": {false, "observe-fenced", func(r *rec) { probe(r).RecordedUTC = "2026-11-23T13:33:53Z" }},
		"entry 0 refused": {false, "observe-fenced", func(r *rec) {
			o := r.Held.Pending.Calls[0].Outcome
			o.Class, o.ReplyCode = "refused", rbdOSDBlocklisted
		}},
		"entry 1 applied after": {false, "observe-fenced", func(r *rec) {
			c := r.Held.Pending.Calls[1]
			fenced(r).ObjectSizes[1], fenced(r).ObjectSHA256[1] = c.BeforeSize+uint64(c.Entry.Length), c.AppliedSHA256
		}},
		"entry 0 absent after": {false, "observe-fenced", func(r *rec) {
			fenced(r).ObjectSizes[0], fenced(r).ObjectSHA256[0] = r.Views["observe-locked"].ObjectSizes[0], r.Views["observe-locked"].ObjectSHA256[0]
		}},
		// Transmission and the replay.
		"entry 1 sent again": {false, "observe-held", func(r *rec) { r.Gate.LargeWrites = 3 }},
		"replay of entry 1": {false, "replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = append(v.InspectOwned, rbdJournalEntryEvent(r.Held.Pending.Calls[1].Entry))
			*v.InspectTotal++
		}},
		"replay commit names entry 1": {false, "replay", func(r *rec) {
			r.ExpectedCommitAfter[0] = rbdJournalPosition{1, 2, 1}
			r.Views["replay"].ImageCommit = slices.Clone(r.ExpectedCommitAfter)
		}},
	}
	for name, c := range cases {
		variants := []sample{{c.erasure, false}}
		if c.erasure {
			variants = append(variants, sample{true, true})
		}
		for _, s := range variants {
			at := slices.Index(stages, c.stage)
			if at < 0 {
				t.Fatalf("%s: unknown stage %s", name, c.stage)
			}
			for _, stage := range stages {
				r := rbdJournalFencedBetweenSample(s.erasure, s.override)
				c.change(r)
				problems := judge(r, slices.Clone(r.Order), stage)
				if before := slices.Index(stages, stage) < at; before && len(problems) != 0 {
					t.Errorf("%s (%+v): refused at %s, before %s: %v", name, s, stage, c.stage, problems)
				} else if !before && len(problems) == 0 {
					t.Errorf("%s (%+v): admitted at %s", name, s, stage)
				}
			}
		}
	}
}
