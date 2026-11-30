package integration_test

import (
	"slices"
	"testing"
)

// rbdJournalErasureRollbackSample is a consistent record of one erasure
// rollback run, built from the rolled-back erasure-coded pre-down restart
// sample: the shard osd.2 is flagged nodown after P at epoch 31 and killed at
// 13:33:49 before the appends, never paused, and started again at 13:34:05,
// after the window and before P.
func rbdJournalErasureRollbackSample() *rbdJournalLostAppendRecord {
	r := rbdJournalErasureBeforeDownSample(true)
	h, p := r.Held, r.Held.Pending
	h.Mode = "erasure-" + rbdJournalVariantRollback
	_, order := rbdJournalHeldPlan(h.Mode)
	r.Order = slices.Clone(order)
	h.Lease = nil
	shard := int32(2)
	k := p.KeepUp
	before := k.After
	before.OSD, before.State, before.Address = 2, []string{"exists", "up"}, "10.0.0.12:6800/1500"
	after := before
	after.Epoch, after.State = 31, []string{"exists", "up", "nodown"}
	k.Commands = append(k.Commands, "osd add-nodown 2")
	k.Shard, k.ShardBefore, k.ShardAfter = &shard, &before, &after
	h.SentAtEpoch, h.NamedEpoch = 31, 31
	for i := range p.Calls {
		c := &p.Calls[i]
		c.NamedEpoch++
		c.Outcome.Submission.MapEpoch = c.NamedEpoch
	}
	for i := range h.Held.Ops {
		o := &h.Held.Ops[i]
		if o.FlagPoint == "started" {
			o.Description = o.Description[:len(o.Description)-len("e30)")] + "e31)"
		} else {
			o.Description = o.Description[:len(o.Description)-len("e38)")] + "e39)"
		}
	}
	for _, read := range []*nativeRBDJournalHeldRead{h.Held} {
		read.Epoch = 31
		for i := range read.Objects {
			read.Objects[i].Epoch = 31
		}
	}
	for i := range p.Dead.Samples {
		p.Dead.Samples[i].Info.Epoch = 31
	}
	p.ShardKill = &rbdJournalHeldKill{Daemon: "osd.2", ExitCode: rbdJournalHeldKilledExit, RequestedUTC: "2026-11-23T13:33:49Z"}
	p.ShardStartedUTC = "2026-11-23T13:34:05Z"
	return r
}

// TestRBDJournalErasureRollbackClaims feeds the erasure rollback claims
// contradictory records: the consistent sample passes at every stage, and
// each change fails at the stage named and not before it.
func TestRBDJournalErasureRollbackClaims(t *testing.T) {
	stages := rbdJournalPrimaryRestartBeforeDownStages
	judge := func(r *rbdJournalLostAppendRecord, stage string) []string {
		r.Order = r.Order[:min(len(r.Order), slices.Index(rbdJournalRollbackOrder, stage)+1)]
		return rbdJournalLostAppendClaims(r, stage)
	}
	for _, stage := range stages {
		if problems := judge(rbdJournalErasureRollbackSample(), stage); len(problems) != 0 {
			t.Fatalf("consistent erasure rollback record refused at %s: %v", stage, problems)
		}
	}
	type rec = rbdJournalLostAppendRecord
	p := func(r *rec) *rbdJournalHeldPending { return r.Held.Pending }
	view := func(r *rec, name string) *rbdJournalLostAppendView { return r.Views[name] }
	cases := map[string]struct {
		stage  string
		change func(*rec)
	}{
		// The killed shard.
		"shard paused instead":      {"observe-held", func(r *rec) { r.Held.Lease = &rbdJournalHeldLease{Daemon: "osd.2"} }},
		"no shard kill":             {"observe-held", func(r *rec) { p(r).ShardKill = nil }},
		"primary killed early":      {"observe-held", func(r *rec) { p(r).ShardKill.Daemon = "osd.0" }},
		"shard stopped, not killed": {"observe-held", func(r *rec) { p(r).ShardKill.ExitCode = 0 }},
		"shard killed after the appends": {"observe-held", func(r *rec) {
			p(r).ShardKill.RequestedUTC = "2026-11-23T13:33:49.6Z"
		}},
		"replicated pool": {"observe-held", func(r *rec) {
			r.Held.Mode = rbdJournalVariantRollback
		}},
		// The flags and the window.
		"shard not flagged": {"observe-primary-dead", func(r *rec) {
			k := p(r).KeepUp
			k.Commands, k.Shard, k.ShardBefore, k.ShardAfter = k.Commands[:1], nil, nil, nil
		}},
		"another shard flagged":    {"observe-primary-dead", func(r *rec) { other := int32(1); p(r).KeepUp.Shard = &other }},
		"shard flag not set":       {"observe-primary-dead", func(r *rec) { p(r).KeepUp.ShardAfter.State = []string{"exists", "up"} }},
		"appends before the flags": {"observe-primary-dead", func(r *rec) { p(r).KeepUp.ShardAfter.Epoch = 32 }},
		"shard marked down in the window": {"observe-primary-dead", func(r *rec) {
			p(r).Dead.Samples[1].Info.Down = []int32{2}
		}},
		// The starts and the rollback.
		"shard started after P":           {"observe-restarted", func(r *rec) { p(r).ShardStartedUTC = "2026-11-23T13:34:11Z" }},
		"shard started within the window": {"observe-restarted", func(r *rec) { p(r).ShardStartedUTC = "2026-11-23T13:33:59Z" }},
		"shard never started":             {"observe-restarted", func(r *rec) { p(r).ShardStartedUTC = "" }},
		"entry 0 kept": {"observe-restarted", func(r *rec) {
			for _, name := range []string{"observe-restarted", "replay"} {
				v := view(r, name)
				v.ObjectSizes[0], v.ObjectSHA256[0] = p(r).Calls[0].BeforeSize+4198, p(r).Calls[0].AppliedSHA256
			}
		}},
		"entry 1 executed": {"observe-restarted", func(r *rec) {
			v := view(r, "observe-restarted")
			v.ObjectSizes[1], v.ObjectSHA256[1] = p(r).Calls[1].BeforeSize+4198, p(r).Calls[1].AppliedSHA256
		}},
		"replay applied entry 0": {"replay", func(r *rec) {
			v := view(r, "replay")
			v.InspectOwned, *v.InspectTotal = []rbdJournalLostAppendEvent{rbdJournalEntryEvent(r.Entry)}, *v.InspectTotal+1
		}},
		"append resent": {"observe-held", func(r *rec) { r.Gate.LargeWrites = 3 }},
	}
	for name, c := range cases {
		at := slices.Index(stages, c.stage)
		if at < 0 {
			t.Fatalf("%s: unknown stage %s", name, c.stage)
		}
		for _, stage := range stages {
			r := rbdJournalErasureRollbackSample()
			c.change(r)
			problems := judge(r, stage)
			if before := slices.Index(stages, stage) < at; before && len(problems) != 0 {
				t.Errorf("%s: refused at %s, before %s: %v", name, stage, c.stage, problems)
			} else if !before && len(problems) == 0 {
				t.Errorf("%s: admitted at %s", name, stage)
			}
		}
	}
}
