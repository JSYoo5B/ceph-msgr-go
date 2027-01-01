package integration_test

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// rbdJournalHeldBreaker removes or truncates one input of a held-request
// record; it reports false when the record has no such input to break.
type rbdJournalHeldBreaker struct {
	name  string
	apply func(r *rbdJournalLostAppendRecord) bool
}

// rbdJournalHeldBreakers are every observation, read and record part the
// held-request and pending-append claims judge, each one missing, and every
// list those claims index, each one cut short. view names the expected
// native observations of the sample.
func rbdJournalHeldBreakers(views []string) []rbdJournalHeldBreaker {
	var out []rbdJournalHeldBreaker
	for _, v := range views {
		out = append(out, rbdJournalHeldBreaker{"view " + v + " missing", func(r *rbdJournalLostAppendRecord) bool { delete(r.Views, v); return true }},
			rbdJournalHeldBreaker{"view " + v + " of another action", func(r *rbdJournalLostAppendRecord) bool { r.Views[v].Action = "observe-other"; return true }})
	}
	reads := map[string]func(h *rbdJournalHeld) **nativeRBDJournalHeldRead{
		"placed": func(h *rbdJournalHeld) **nativeRBDJournalHeldRead { return &h.Placed },
		"held":   func(h *rbdJournalHeld) **nativeRBDJournalHeldRead { return &h.Held },
		"settled": func(h *rbdJournalHeld) **nativeRBDJournalHeldRead {
			return &h.Settled
		},
		"lost": func(h *rbdJournalHeld) **nativeRBDJournalHeldRead { return &h.Lost },
		"back": func(h *rbdJournalHeld) **nativeRBDJournalHeldRead {
			if h.Pending == nil {
				var none *nativeRBDJournalHeldRead
				return &none
			}
			return &h.Pending.Back
		},
	}
	for _, name := range slices.Sorted(maps.Keys(reads)) {
		at := reads[name]
		out = append(out,
			rbdJournalHeldBreaker{name + " read missing", func(r *rbdJournalLostAppendRecord) bool {
				p := at(r.Held)
				if *p == nil {
					return false
				}
				*p = nil
				return true
			}},
			rbdJournalHeldBreaker{name + " read with one placement", func(r *rbdJournalLostAppendRecord) bool {
				p := at(r.Held)
				if *p == nil {
					return false
				}
				(*p).Objects = (*p).Objects[:1]
				return true
			}},
			rbdJournalHeldBreaker{name + " read without placements", func(r *rbdJournalLostAppendRecord) bool {
				p := at(r.Held)
				if *p == nil {
					return false
				}
				(*p).Objects = nil
				return true
			}},
			rbdJournalHeldBreaker{name + " read without its PG query", func(r *rbdJournalLostAppendRecord) bool {
				p := at(r.Held)
				if *p == nil || (*p).Query == nil {
					return false
				}
				(*p).Query = nil
				return true
			}},
			rbdJournalHeldBreaker{name + " read whose PG has no acting set", func(r *rbdJournalLostAppendRecord) bool {
				p := at(r.Held)
				if *p == nil || len((*p).Objects) == 0 {
					return false
				}
				for i := range (*p).Objects {
					(*p).Objects[i].Acting = nil
				}
				return true
			}})
	}
	part := func(name string, f func(r *rbdJournalLostAppendRecord) bool) {
		out = append(out, rbdJournalHeldBreaker{name, f})
	}
	part("PG C held without placement", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Held.Third == nil {
			return false
		}
		r.Held.Held.Third.Objects = nil
		return true
	})
	part("empty multi object name", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Multi == nil {
			return false
		}
		r.Entry.ObjectName = ""
		return true
	})
	part("gate state missing", func(r *rbdJournalLostAppendRecord) bool { r.Gate = nil; return true })
	part("outcome missing", func(r *rbdJournalLostAppendRecord) bool { r.Outcome = nil; return true })
	part("dial count missing", func(r *rbdJournalLostAppendRecord) bool { r.DialsTotal = nil; return true })
	// A read that lists no op (the lock-paused cell's PG A) has none to
	// take away.
	part("held ops missing", func(r *rbdJournalLostAppendRecord) bool {
		had := len(r.Held.Held.Ops) != 0
		r.Held.Held.Ops = nil
		return had
	})
	part("held op without events", func(r *rbdJournalLostAppendRecord) bool {
		if len(r.Held.Held.Ops) == 0 {
			return false
		}
		for i := range r.Held.Held.Ops {
			r.Held.Held.Ops[i].Events = nil
		}
		return true
	})
	part("ping missing", func(r *rbdJournalLostAppendRecord) bool { r.Held.PingBefore = nil; return true })
	part("subject acting set missing", func(r *rbdJournalLostAppendRecord) bool { r.Held.GoActing = nil; return true })
	part("lease missing", func(r *rbdJournalLostAppendRecord) bool { ok := r.Held.Lease != nil; r.Held.Lease = nil; return ok })
	part("kill missing", func(r *rbdJournalLostAppendRecord) bool { ok := r.Held.Kill != nil; r.Held.Kill = nil; return ok })
	part("reconnect missing", func(r *rbdJournalLostAppendRecord) bool {
		ok := r.Held.Reconnect != nil
		r.Held.Reconnect = nil
		return ok
	})
	part("dials before close missing", func(r *rbdJournalLostAppendRecord) bool {
		ok := r.DialsBeforeClose != nil
		r.DialsBeforeClose = nil
		return ok
	})
	part("primary change missing", func(r *rbdJournalLostAppendRecord) bool {
		ok := r.Held.PrimaryChange != nil
		r.Held.PrimaryChange = nil
		return ok
	})
	part("primary change without placements", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.PrimaryChange == nil {
			return false
		}
		r.Held.PrimaryChange.Objects = nil
		return true
	})
	part("primary change to no acting set", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.PrimaryChange == nil {
			return false
		}
		for i := range r.Held.PrimaryChange.Objects {
			r.Held.PrimaryChange.Objects[i].After.Acting, r.Held.PrimaryChange.Objects[i].After.Up = nil, nil
		}
		return true
	})
	part("advance missing", func(r *rbdJournalLostAppendRecord) bool { ok := r.Held.Advance != nil; r.Held.Advance = nil; return ok })
	part("pending appends missing", func(r *rbdJournalLostAppendRecord) bool {
		ok := r.Held.Pending != nil
		r.Held.Pending = nil
		return ok
	})
	part("one pending append fewer", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Pending == nil {
			return false
		}
		r.Held.Pending.Calls = r.Held.Pending.Calls[:len(r.Held.Pending.Calls)-1]
		return true
	})
	part("a pending append's outcome missing", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Pending == nil {
			return false
		}
		r.Held.Pending.Calls[len(r.Held.Pending.Calls)-1].Outcome = nil
		return true
	})
	part("fenced part missing", func(r *rbdJournalLostAppendRecord) bool { ok := r.Held.Fenced != nil; r.Held.Fenced = nil; return ok })
	part("fence receipt missing", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Fenced == nil {
			return false
		}
		r.Held.Fenced.Fence = nil
		return true
	})
	part("fence probe missing", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Fenced == nil {
			return false
		}
		r.Held.Fenced.Refusal = nil
		return true
	})
	part("primary alignment missing", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Fenced == nil || r.Held.Fenced.Align == nil {
			return false
		}
		r.Held.Fenced.Align = nil
		return true
	})
	part("nodown receipt missing", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Pending == nil || r.Held.Pending.KeepUp == nil {
			return false
		}
		r.Held.Pending.KeepUp = nil
		return true
	})
	part("primary-dead window missing", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Pending == nil || r.Held.Pending.Dead == nil {
			return false
		}
		r.Held.Pending.Dead = nil
		return true
	})
	part("primary-dead window without samples", func(r *rbdJournalLostAppendRecord) bool {
		if r.Held.Pending == nil || r.Held.Pending.Dead == nil {
			return false
		}
		r.Held.Pending.Dead.Samples = nil
		return true
	})
	part("setup inspection missing", func(r *rbdJournalLostAppendRecord) bool {
		v := r.Views["setup"]
		v.InspectTotal, v.InspectErrors = nil, nil
		return true
	})
	part("replay inspection missing", func(r *rbdJournalLostAppendRecord) bool {
		v := r.Views["replay"]
		v.InspectTotal, v.InspectErrors = nil, nil
		return true
	})
	return out
}

// rbdJournalHeldJudgeSafely judges r at stage and reports a panic as a
// failure of its own.
func rbdJournalHeldJudgeSafely(r *rbdJournalLostAppendRecord, stage string) (problems []string, panicked any) {
	defer func() { panicked = recover() }()
	_, order := rbdJournalHeldPlan(r.Held.Mode)
	r.Order = slices.Clone(order[:slices.Index(order, stage)+1])
	return rbdJournalLostAppendClaims(r, stage), nil
}

// TestRBDJournalHeldClaimsRefuseMissingInputs breaks every input of every
// held-request and pending-append sample, one at a time: an expected native
// observation or fixture read missing, of another action, with its lists cut
// short or its PG query gone, and every other record part the claims judge.
// No stage may panic. Once detected, a missing input must keep failing
// at every later stage, and every break must be refused at the final stage.
func TestRBDJournalHeldClaimsRefuseMissingInputs(t *testing.T) {
	samples := map[string]func() *rbdJournalLostAppendRecord{}
	for _, mode := range []string{rbdJournalVariantReplicaHold, rbdJournalVariantHeldPrimaryChange, rbdJournalVariantDeadPrimary} {
		samples[mode] = func() *rbdJournalLostAppendRecord { return rbdJournalHeldSample(mode) }
	}
	for _, mode := range []string{rbdJournalVariantPendingHold, rbdJournalVariantPrimaryRestart} {
		samples[mode] = func() *rbdJournalLostAppendRecord { return rbdJournalHeldPendingSample(mode) }
	}
	samples[rbdJournalVariantPrimaryRestartBeforeDown] = rbdJournalBeforeDownSample
	samples["erasure-"+rbdJournalVariantPrimaryRestartBeforeDown] = func() *rbdJournalLostAppendRecord { return rbdJournalErasureBeforeDownSample(false) }
	samples["erasure-"+rbdJournalVariantPrimaryRestartBeforeDown+", rolled back"] = func() *rbdJournalLostAppendRecord { return rbdJournalErasureBeforeDownSample(true) }
	samples[rbdJournalVariantFencedPendingHold] = func() *rbdJournalLostAppendRecord { return rbdJournalFencedPendingSample(false, false) }
	samples["erasure-"+rbdJournalVariantFencedPendingHold] = func() *rbdJournalLostAppendRecord { return rbdJournalFencedPendingSample(true, false) }
	samples["erasure-"+rbdJournalVariantFencedPendingHold+", overridden"] = func() *rbdJournalLostAppendRecord { return rbdJournalFencedPendingSample(true, true) }
	samples["erasure-"+rbdJournalVariantRollback] = rbdJournalErasureRollbackSample
	samples["erasure-"+rbdJournalVariantFencedSpread] = rbdJournalFencedSpreadSample
	samples[rbdJournalVariantMultiPGHold] = func() *rbdJournalLostAppendRecord { return rbdJournalMultiPGSample(false, false) }
	samples["erasure-"+rbdJournalVariantMultiPGHold] = func() *rbdJournalLostAppendRecord { return rbdJournalMultiPGSample(true, false) }
	samples[rbdJournalVariantMultiPGFenced] = func() *rbdJournalLostAppendRecord { return rbdJournalMultiPGSample(false, true) }
	samples["erasure-"+rbdJournalVariantMultiPGFenced] = func() *rbdJournalLostAppendRecord { return rbdJournalMultiPGSample(true, true) }
	samples[rbdJournalVariantMultiPGThree] = func() *rbdJournalLostAppendRecord { return rbdJournalMultiPGThreeSample(false) }
	samples["erasure-"+rbdJournalVariantMultiPGThree] = func() *rbdJournalLostAppendRecord { return rbdJournalMultiPGThreeSample(true) }
	samples[rbdJournalVariantMultiPGThreeFenced] = rbdJournalMultiPGThreeFencedSample
	samples[rbdJournalVariantMultiPGLockPaused] = rbdJournalMultiPGLockPausedSample
	samples[rbdJournalVariantFencedBetween] = func() *rbdJournalLostAppendRecord { return rbdJournalFencedBetweenSample(false, false) }
	samples["erasure-"+rbdJournalVariantFencedBetween] = func() *rbdJournalLostAppendRecord { return rbdJournalFencedBetweenSample(true, false) }
	samples["erasure-"+rbdJournalVariantFencedBetween+", overridden"] = func() *rbdJournalLostAppendRecord { return rbdJournalFencedBetweenSample(true, true) }
	for _, name := range slices.Sorted(maps.Keys(samples)) {
		sample := samples[name]
		mode := sample().Held.Mode
		// A read of one followed object cannot be cut to one placement.
		single := len(sample().Held.Placed.Objects) == 1
		stages, _ := rbdJournalHeldPlan(mode)
		final := stages[len(stages)-1]
		breakers := rbdJournalHeldBreakers(slices.Sorted(maps.Keys(sample().Views)))
		applied := 0
		for _, b := range breakers {
			if single && strings.HasSuffix(b.name, " read with one placement") {
				continue
			}
			detected := false
			for _, stage := range stages {
				r := sample()
				if !b.apply(r) {
					continue
				}
				problems, panicked := rbdJournalHeldJudgeSafely(r, stage)
				if panicked != nil {
					t.Errorf("%s, %s: the claims panicked at %s: %v", name, b.name, stage, panicked)
				} else if len(problems) > 0 {
					detected = true
				} else if detected || stage == final {
					t.Errorf("%s, %s: admitted at %s", name, b.name, stage)
				}
				if stage == final {
					applied++
				}
			}
		}
		if applied < len(sample().Views)*2+10 {
			t.Fatalf("%s: only %d breaks applied", name, applied)
		}
	}
}

// A later unrelated refusal must not hide the first missing witness.
func TestRBDJournalNativeClaimReasons(t *testing.T) {
	type record = rbdJournalLostAppendRecord
	held := func() *record { return rbdJournalHeldSample(rbdJournalVariantReplicaHold) }
	pending := func() *record { return rbdJournalHeldPendingSample(rbdJournalVariantPendingHold) }
	for _, tc := range []struct {
		sample        func() *record
		stage, reason string
		change        func(*record)
	}{
		{held, "observe-held", "observe-held: OSDs [2] are down", func(r *record) { r.Held.Held.Down = []int32{2} }},
		{held, "observe-answered", "observe-answered: journal object 1 changed", func(r *record) { r.Views["observe-answered"].ObjectSizes[1]++ }},
		{pending, "observe-held", "observe-held: OSDs [1] are down", func(r *record) { r.Held.Held.Down = []int32{1} }},
		{pending, "observe-answered", "observe-settled: OSDs [1] are down", func(r *record) { r.Held.Settled.Down = []int32{1} }},
		{func() *record { return rbdJournalHeldPendingSample(rbdJournalVariantPrimaryRestart) }, "observe-recorded", "observe-primary-lost: the PG is not active in a newer interval", func(r *record) {
			r.Held.Lost.Query.SameIntervalSince = r.Held.Placed.Query.SameIntervalSince
		}},
		{rbdJournalBeforeDownSample, "observe-restarted", "observe-primary-back: osd.0 is not up again with every OSD up", func(r *record) { r.Held.Pending.Back.Down = []int32{2} }},
		{func() *record { return rbdJournalMultiPGSample(false, false) }, "observe-held", "split-primary: PG B", func(r *record) {
			b := r.Held.Multi.Split2
			b.Before.PGID, b.After.PGID = r.Held.Placed.PGID, r.Held.Placed.PGID
		}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			r := tc.sample()
			stages, _ := rbdJournalHeldPlan(r.Held.Mode)
			at := slices.Index(stages, tc.stage)
			if at < 0 {
				t.Fatal("unknown stage", tc.stage)
			}
			tc.change(r)
			for i, stage := range stages {
				problems, panicked := rbdJournalHeldJudgeSafely(r, stage)
				if panicked != nil {
					t.Fatal(stage, panicked)
				}
				if i < at && len(problems) != 0 {
					t.Fatal("premature refusal", stage, problems)
				}
				if i >= at && !slices.ContainsFunc(problems, func(s string) bool { return strings.HasPrefix(s, tc.reason) }) {
					t.Fatalf("%s: want %s, got %v", stage, tc.reason, problems)
				}
			}
		})
	}
}
