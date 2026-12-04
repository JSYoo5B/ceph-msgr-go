package integration_test

import (
	"slices"
	"testing"
)

// rbdJournalFencedSpreadSample is a consistent record of one fenced spread
// run, built from the erasure-coded fenced pending sample: the journal PG on
// acting set [0, 1, 2] is led by its CRUSH primary P (osd.0) while the image
// header's primary H is osd.2, so align-primary changes nothing and osd.1,
// neither, is paused. Entry 0 (transaction 10) is held at P when the fence
// comes, the stat to H is refused as transaction 13, and entry 1, sent on
// P's connection after it as transaction 14, is refused at once by P too.
// A new client, client.4900 with its own nonce, then stats the image header
// at H and journal object 1 at P, both answered 0. Entry 0 is answered 0
// after the resume, journal object 0 alone holds its entry and native
// librbd replays entry 0 alone.
func rbdJournalFencedSpreadSample() *rbdJournalLostAppendRecord {
	n := func(v int) *int { return &v }
	r := rbdJournalFencedPendingSample(true, false)
	h, p, f := r.Held, r.Held.Pending, r.Held.Fenced
	h.Mode = "erasure-" + rbdJournalVariantFencedSpread
	_, order := rbdJournalHeldPlan(h.Mode)
	r.Order = slices.Clone(order)
	h.HeaderPrimary, h.Replica, h.Lease.Daemon = 2, 1, "osd.1"
	f.Align.Header.ActingPrimary, f.Align.Header.UpPrimary = 2, 2
	p.Calls = p.Calls[:2]
	second := &p.Calls[rbdJournalFencedSpreadEntry]
	second.Hold = rbdJournalHoldRefused
	o := second.Outcome
	o.Class, o.Error, o.ReplyCode, o.ReplyTransaction, o.ReplyMapEpoch, o.OperationCode, o.RecordedUTC = "refused", "ceph: OSD result code -108", rbdOSDBlocklisted, 14, 31, nil,
		"2026-11-23T13:33:51Z"
	o.Submission.Transaction = 14
	// The requests the subject was refused on, as it sent them.
	header := rbdRoute{Object: "rbd_header.ab", Pool: 3, PGID: "3.0", Primary: 2, Epoch: 30}
	journal := rbdRoute{Object: second.Entry.ObjectName, Pool: 4, PGID: "4.0", Primary: 0, Epoch: 30}
	for _, q := range []struct {
		label string
		route rbdRoute
		tid   uint64
	}{{"stat_fenced", header, 13}, {second.Label, journal, 14}} {
		e := rbdWriteRequestEvidence{Label: q.label, Route: q.route, Transaction: q.tid}
		e.Submission.Transaction = q.tid
		r.Requests = append(r.Requests, e)
	}
	control := func(tid uint64) rbdLockOwnerLossAttempt {
		x := rbdLockOwnerLossAttempt{Label: "stat_control", Invocations: 1, Class: "applied", ReplyTransaction: tid, ReplyMapEpoch: 31, OperationResults: []int32{0}}
		x.Submission.Transaction, x.Submission.GlobalID, x.Submission.MapEpoch = tid, 4900, 30
		return x
	}
	f.Control = &rbdJournalFenceControl{GlobalID: 4900, AddressNonce: 77, Routes: []rbdRoute{header, journal}, Stats: []rbdLockOwnerLossAttempt{control(1), control(2)}}
	only := func(ops []nativeRBDJournalHeldOp) []nativeRBDJournalHeldOp {
		return slices.DeleteFunc(slices.Clone(ops), func(op nativeRBDJournalHeldOp) bool { return op.Transaction != 10 })
	}
	h.Held.Ops, f.Fence.Ops = only(h.Held.Ops), only(f.Fence.Ops)
	f.Fence.Also = append(f.Fence.Also, struct {
		PGID  string `json:"pgid"`
		Epoch uint32 `json:"epoch"`
		State string `json:"state"`
	}{"3.0", 31, "active+clean"})
	r.Gate.LargeWrites, r.Gate.Connections, r.DialsTotal, h.AppendConnection = 2, 2, n(2), 2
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

// TestRBDJournalFencedSpreadClaims feeds the fenced spread claims
// contradictory records: the consistent sample, and the one whose journal PG
// the alignment moved apart from the header's primary, pass at every stage,
// and each change fails at the stage named and not before it.
func TestRBDJournalFencedSpreadClaims(t *testing.T) {
	stages := rbdJournalFencedPendingHoldStages
	judge := func(r *rbdJournalLostAppendRecord, stage string) []string {
		r.Order = r.Order[:min(len(r.Order), slices.Index(rbdJournalFencedSpreadOrder, stage)+1)]
		return rbdJournalLostAppendClaims(r, stage)
	}
	// moved: CRUSH led the journal PG from the header's OSD (osd.0), so the
	// override made osd.1, its next member, the primary; osd.2 is paused.
	moved := func() *rbdJournalLostAppendRecord {
		r := rbdJournalFencedSpreadSample()
		h, f := r.Held, r.Held.Fenced
		h.HeaderPrimary, h.Primary, h.Replica, h.Lease.Daemon = 0, 1, 2, "osd.2"
		f.Align.Header.ActingPrimary, f.Align.Header.UpPrimary = 0, 0
		f.Align.After.ActingPrimary, f.Align.Commands = 1, []string{"osd primary-temp 4.0 1"}
		f.Fence.OSD, h.Held.OSD = 1, 1
		r.Requests[0].Route.Primary, r.Requests[1].Route.Primary = 0, 1
		f.Control.Routes[0].Primary, f.Control.Routes[1].Primary = 0, 1
		for _, ops := range [][]nativeRBDJournalHeldOp{h.Held.Ops, f.Fence.Ops} {
			for i := range ops {
				ops[i].OSD = 1
			}
		}
		for _, read := range []*nativeRBDJournalHeldRead{h.Placed, h.Held, h.Settled} {
			read.Objects[0].ActingPrimary = 1
			q := *read.Query
			shard := int32(1)
			q.Shard, q.Peers = &shard, slices.Clone(q.Peers)
			for i := range q.Peers {
				if q.Peers[i].Peer == 1 {
					zero := int32(0)
					q.Peers[i].Peer, q.Peers[i].Shard = 0, &zero
				}
			}
			read.Query = &q
		}
		return r
	}
	for name, sample := range map[string]func() *rbdJournalLostAppendRecord{"crush primary apart": rbdJournalFencedSpreadSample, "moved apart": moved} {
		for _, stage := range stages {
			if problems := judge(sample(), stage); len(problems) != 0 {
				t.Fatalf("consistent fenced spread record (%s) refused at %s: %v", name, stage, problems)
			}
		}
	}
	type rec = rbdJournalLostAppendRecord
	f := func(r *rec) *rbdJournalFenced { return r.Held.Fenced }
	second := func(r *rec) *rbdJournalLostAppendOutcome {
		return r.Held.Pending.Calls[rbdJournalFencedSpreadEntry].Outcome
	}
	cases := map[string]struct {
		stage  string
		change func(*rec)
	}{
		"journal PG led by the header's primary": {"observe-held", func(r *rec) { r.Held.HeaderPrimary, f(r).Align.Header.ActingPrimary = 0, 0 }},
		"header's primary paused": {"observe-held", func(r *rec) {
			r.Held.Replica, r.Held.Lease.Daemon = 2, "osd.2"
		}},
		"aligned instead":            {"observe-held", func(r *rec) { f(r).Align.Commands = []string{"osd primary-temp 4.0 2"} }},
		"entry 1 before the fence":   {"observe-held", func(r *rec) { r.Held.Held.Ops = append(r.Held.Held.Ops, r.Held.Held.Ops[0]) }},
		"probe on the append's OSD":  {"refusal_recorded", func(r *rec) { f(r).Refusal.Code, f(r).Refusal.ErrorCode, f(r).Refusal.Class = 0, 0, "applied" }},
		"header PG behind the fence": {"refusal_recorded", func(r *rec) { f(r).Fence.Also[0].Epoch = 30 }},
		"header PG not waited for":   {"refusal_recorded", func(r *rec) { f(r).Fence.Also = nil }},
		// The behaviour of an owner whose connections had a nonce each:
		// entry 1 admitted on P's connection and applied.
		"entry 1 admitted": {"observe-fenced", func(r *rec) {
			o := second(r)
			o.Class, o.Error, o.ReplyCode = "applied", "", 0
		}},
		"entry 1 refused before the fence": {"observe-fenced", func(r *rec) { second(r).ReplyMapEpoch = 30 }},
		"entry 1 refused after the resume": {"observe-fenced", func(r *rec) { second(r).RecordedUTC = "2026-11-23T13:33:53Z" }},
		"entry 1 before the probe": {"observe-fenced", func(r *rec) {
			second(r).Submission.Transaction, second(r).ReplyTransaction = 12, 12
		}},
		"entry 1 unknown": {"observe-fenced", func(r *rec) {
			o := second(r)
			o.Class, o.UnknownOutcome, o.ReplyTransaction = "uncertain", true, 0
		}},
		"entry 1 present after": {"observe-fenced", func(r *rec) {
			v, c := r.Views["observe-fenced"], r.Held.Pending.Calls[rbdJournalFencedSpreadEntry]
			v.ObjectSizes[1], v.ObjectSHA256[1] = c.BeforeSize+uint64(c.Entry.Length), c.AppliedSHA256
		}},
		"control missing":             {"observe-fenced", func(r *rec) { f(r).Control = nil }},
		"control is the subject":      {"observe-fenced", func(r *rec) { f(r).Control.GlobalID = r.SubjectGlobalID }},
		"control with the same nonce": {"observe-fenced", func(r *rec) { f(r).Control.AddressNonce = r.SubjectAddressNonce }},
		"control refused": {"observe-fenced", func(r *rec) {
			x := &f(r).Control.Stats[1]
			x.Class, x.Code, x.ErrorCode = "refused", rbdOSDBlocklisted, rbdOSDBlocklisted
		}},
		"control before the fence": {"observe-fenced", func(r *rec) { f(r).Control.Stats[0].ReplyMapEpoch = 30 }},
		"control of one OSD": {"observe-fenced", func(r *rec) {
			f(r).Control.Routes, f(r).Control.Stats = f(r).Control.Routes[:1], f(r).Control.Stats[:1]
		}},
		"control of another object":        {"observe-fenced", func(r *rec) { f(r).Control.Routes[1].Object = "journal_data.3.ab.2" }},
		"control unknown":                  {"observe-fenced", func(r *rec) { f(r).Control.Stats[0].UnknownOutcome = true }},
		"appends on the lock's connection": {"replay", func(r *rec) { r.Held.AppendConnection = 1 }},
		"one connection":                   {"replay", func(r *rec) { n := 1; r.DialsTotal, r.Gate.Connections = &n, 1 }},
		"replay with entry 1": {"replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = append(v.InspectOwned, rbdJournalEntryEvent(r.Held.Pending.Calls[1].Entry))
			*v.InspectTotal++
		}},
	}
	for name, c := range cases {
		at := slices.Index(stages, c.stage)
		if at < 0 {
			t.Fatalf("%s: unknown stage %s", name, c.stage)
		}
		for _, stage := range stages {
			r := rbdJournalFencedSpreadSample()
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
