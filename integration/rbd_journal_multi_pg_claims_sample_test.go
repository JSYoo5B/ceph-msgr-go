package integration_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// rbdJournalMultiPGSample is a consistent record of one multi-PG run, built
// from the pending-hold sample (or, fenced, the fenced pending sample) with
// two entries: the journal pool is pool 4, PG A (4.0) on [0, 1, 2] led by
// osd.0, the header's primary, and PG B (4.1) on [1, 2, 0] led by osd.1;
// osd.2 is paused. Entry 0 is transaction 10 at osd.0 on connection 1,
// entry 1 transaction 11 at osd.1 on connection 2; both are answered 0
// after the resume and native librbd replays both. Fenced, the stat of PG
// A's probe object is refused as transaction 13 and the stat of PG B's, on
// B's connection, as transaction 14; a new client, client.4900 with its own
// nonce, stats both probe objects, each answered -2.
func rbdJournalMultiPGSample(erasure, fenced bool) *rbdJournalLostAppendRecord {
	return rbdJournalMultiPGSampleOf(erasure, fenced, false, false)
}

// rbdJournalMultiPGThreeSample is a consistent record of one three-PG run:
// the multi-PG hold sample in a four-PG pool with a third entry, entry 2,
// in PG C (4.2) on [2, 0, 1] led by osd.2, the paused member, on connection
// 3 dialled before the pause. Its transaction 12 is listed by no primary,
// and it is answered 0 after the resume.
func rbdJournalMultiPGThreeSample(erasure bool) *rbdJournalLostAppendRecord {
	return rbdJournalMultiPGSampleOf(erasure, false, true, false)
}

// rbdJournalMultiPGThreeFencedSample is a consistent record of one three-PG
// fenced run: the three-PG sample fenced at epoch 31 while held, the stats
// of PG A and PG B refused as transactions 13 and 14 and the new client's
// admitted; entry 2, read by C's primary only after the resume, is refused
// with -108 at epoch 31, so journal object 2 is unchanged and native librbd
// replays entries 0 and 1. PG C queries at epoch 31 once settled.
func rbdJournalMultiPGThreeFencedSample() *rbdJournalLostAppendRecord {
	return rbdJournalMultiPGSampleOf(false, true, true, false)
}

// rbdJournalMultiPGThreeFencedAdmittedSample is the other consistent
// three-PG fenced record: C's primary executed entry 2 before its PG had
// the fenced map, answered 0 at epoch 30, and native librbd replays the
// three entries.
func rbdJournalMultiPGThreeFencedAdmittedSample() *rbdJournalLostAppendRecord {
	return rbdJournalMultiPGSampleOf(false, true, true, true)
}

// rbdJournalMultiPGLockPausedSample is a consistent record of one
// lock-paused run: the two-PG hold sample with osd.0, PG A's primary and
// the header's, paused instead of osd.2. PG A is read for its placement
// only while held; entry 0, on the lock's connection, is listed by no
// primary and answered 0 after the resume; entry 1 is held at osd.1 for the
// paused member as B's replica.
func rbdJournalMultiPGLockPausedSample() *rbdJournalLostAppendRecord {
	r := rbdJournalMultiPGSample(false, false)
	h := r.Held
	h.Mode = rbdJournalVariantMultiPGLockPaused
	_, order := rbdJournalHeldPlan(h.Mode)
	r.Order = slices.Clone(order)
	h.Pending.Calls[0].Hold = rbdJournalHoldUnread
	h.Replica, h.Lease.Daemon = 0, "osd.0"
	h.Held.Query, h.Held.OSD, h.Held.Ops = nil, -1, []nativeRBDJournalHeldOp{}
	return r
}

func rbdJournalMultiPGSampleOf(erasure, fenced, three, admitted bool) *rbdJournalLostAppendRecord {
	n := func(v int) *int { return &v }
	var r *rbdJournalLostAppendRecord
	mode := rbdJournalVariantMultiPGHold
	if three {
		mode = rbdJournalVariantMultiPGThree
	}
	if fenced {
		mode = rbdJournalVariantMultiPGFenced
		if three {
			mode = rbdJournalVariantMultiPGThreeFenced
		}
		r = rbdJournalFencedPendingSample(erasure, false)
		r.Held.Fenced.Align = nil
	} else {
		r = rbdJournalHeldPendingSample(rbdJournalVariantPendingHold)
		if erasure {
			rbdJournalPendingErasure(r, []int32{0, 1, 2})
		}
		for i := range r.Held.Pending.Calls {
			o := r.Held.Pending.Calls[i].Outcome
			o.Class, o.UnknownOutcome, o.Canceled, o.Error, o.ReplyTransaction, o.RecordedUTC = "applied", false, false, "", o.Submission.Transaction, "2026-11-23T13:33:53Z"
		}
		r.Held.Pending.CanceledUTC = ""
	}
	h, p := r.Held, r.Held.Pending
	h.Mode = mode
	if erasure {
		h.Mode = "erasure-" + mode
		zero := int32(0)
		for i := range p.Calls {
			p.Calls[i].Outcome.OperationCode = &zero
		}
	}
	_, order := rbdJournalHeldPlan(h.Mode)
	r.Order = slices.Clone(order)
	if three {
		p.Calls[2].Hold = rbdJournalHoldUnread
	} else {
		p.Calls = p.Calls[:2]
	}
	// Each answering PG had the map the appends named.
	for i := range p.Calls {
		p.Calls[i].Outcome.ReplyMapEpoch = 30
	}
	h.JournalPool, h.JournalPoolID, h.HeaderPrimary = "ceph-msgr-rbd2-"+r.Token, 4, 0
	// PG A: journal object 0 alone, in pool 4.
	for _, read := range []*nativeRBDJournalHeldRead{h.Placed, h.Held, h.Settled} {
		if len(read.Objects) == 3 {
			read.Objects = read.Objects[1:2]
		}
		read.Objects[0].Pool, read.Objects[0].PoolID, read.Objects[0].PGID, read.PGID = h.JournalPool, 4, "4.0", "4.0"
	}
	only := func(ops []nativeRBDJournalHeldOp) []nativeRBDJournalHeldOp {
		return slices.DeleteFunc(slices.Clone(ops), func(op nativeRBDJournalHeldOp) bool { return op.Transaction != 10 })
	}
	entry1 := h.Held.Ops[slices.IndexFunc(h.Held.Ops, func(op nativeRBDJournalHeldOp) bool { return op.Transaction == 11 })]
	h.Held.Ops = only(h.Held.Ops)
	// PG B.
	second := []int32{1, 2, 0}
	place := nativeRBDJournalPlacement{Epoch: 30, Pool: h.JournalPool, PoolID: 4, Object: "journal_data.3.ab.1", RawPGID: "4.21", PGID: "4.1", Up: second, UpPrimary: 1,
		Acting: second, ActingPrimary: 1}
	query := func(epoch uint32, last string) *nativeRBDJournalPGQuery {
		q := &nativeRBDJournalPGQuery{State: "active+clean", Epoch: epoch, Up: second, Acting: second, LastUpdate: last, SameIntervalSince: 21, SameUpSince: 21, SamePrimarySince: 21,
			LastEpochStarted: 22}
		for i, peer := range second[1:] {
			q.Peers = append(q.Peers, nativeRBDJournalPGPeer{Peer: peer, LastUpdate: last})
			if erasure {
				shard := int32(i + 1)
				q.Peers[i].Shard = &shard
			}
		}
		if erasure {
			zero := int32(0)
			q.Shard = &zero
		}
		return q
	}
	entry1.OSD, entry1.Description = 1, strings.Replace(entry1.Description, "e30)", "e30)", 1)
	if !erasure {
		entry1.Events = slices.Clone(entry1.Events)
		entry1.Events[slices.Index(entry1.Events, "waiting for subops from 1,2")] = "waiting for subops from 0,2"
	}
	h.Placed.Second = &nativeRBDJournalHeldRead{Objects: []nativeRBDJournalPlacement{place}, PGID: "4.1", Query: query(30, "29'40"), OSD: -1, Epoch: 30, Down: []int32{}, Settled: true, Polls: 1}
	h.Held.Second = &nativeRBDJournalHeldRead{Objects: []nativeRBDJournalPlacement{place}, PGID: "4.1", Query: query(30, "30'43"), OSD: 1, Ops: []nativeRBDJournalHeldOp{entry1},
		Epoch: 30, Down: []int32{}, Settled: true, Polls: 1}
	h.Settled.Second = &nativeRBDJournalHeldRead{Objects: []nativeRBDJournalPlacement{place}, PGID: "4.1", Query: query(30, "30'44"), OSD: -1, Epoch: 30, Down: []int32{}, Settled: true,
		Polls: 1}
	header := nativeRBDJournalPlacement{Epoch: 30, Pool: r.Pool, PoolID: r.PoolID, Object: "rbd_header.ab", RawPGID: "3.e3", PGID: "3.0", Up: []int32{0, 1, 2}, UpPrimary: 0,
		Acting: []int32{0, 1, 2}, ActingPrimary: 0}
	m := &rbdJournalMultiPG{SecondPrimary: 1, SecondActing: second, Hashes: []uint32{0x10, 0x21}, Connections: []int{1, 2},
		Split:  &nativeRBDJournalSplit{Attempts: 1, Objects: []string{"journal_data.3.ab.0", "journal_data.3.ab.1"}, Hashes: []uint32{0x10, 0x21}, PGs: []int{0, 1}},
		Align:  &nativeRBDJournalAlign{Header: header, Before: h.Placed.Objects[0], After: h.Placed.Objects[0], Commands: []string{}, Query: h.Placed.Query, Polls: 1},
		Split2: &nativeRBDJournalAlign{Header: header, Before: place, After: place, Commands: []string{}, Query: h.Placed.Second.Query, Polls: 1}}
	h.Multi = m
	r.Gate.LargeWrites, r.Gate.Connections, r.DialsTotal, h.AppendConnection = 2, 2, n(2), 1
	if three {
		// PG C, led by the paused osd.2, read without a query while held.
		third := []int32{2, 0, 1}
		placeC := nativeRBDJournalPlacement{Epoch: 30, Pool: h.JournalPool, PoolID: 4, Object: "journal_data.3.ab.2", RawPGID: "4.32", PGID: "4.2", Up: third, UpPrimary: 2,
			Acting: third, ActingPrimary: 2}
		queryC := func(last string) *nativeRBDJournalPGQuery {
			q := query(30, last)
			q.Up, q.Acting, q.Peers = third, third, nil
			for i, peer := range third[1:] {
				q.Peers = append(q.Peers, nativeRBDJournalPGPeer{Peer: peer, LastUpdate: last})
				if erasure {
					shard := int32(i + 1)
					q.Peers[i].Shard = &shard
				}
			}
			return q
		}
		h.Placed.Third = &nativeRBDJournalHeldRead{Objects: []nativeRBDJournalPlacement{placeC}, PGID: "4.2", Query: queryC("29'40"), OSD: -1, Epoch: 30, Down: []int32{},
			Settled: true, Polls: 1}
		h.Held.Third = &nativeRBDJournalHeldRead{Objects: []nativeRBDJournalPlacement{placeC}, PGID: "4.2", OSD: -1, Ops: []nativeRBDJournalHeldOp{}, Epoch: 30, Down: []int32{},
			Settled: true, Polls: 1}
		h.Settled.Third = &nativeRBDJournalHeldRead{Objects: []nativeRBDJournalPlacement{placeC}, PGID: "4.2", Query: queryC("30'45"), OSD: -1, Epoch: 30, Down: []int32{},
			Settled: true, Polls: 1}
		m.ThirdPrimary, m.ThirdActing, m.Hashes, m.Connections = 2, third, append(m.Hashes, 0x32), []int{1, 2, 3}
		m.Split.Objects, m.Split.Hashes, m.Split.PGs = append(m.Split.Objects, "journal_data.3.ab.2"), append(m.Split.Hashes, 0x32), append(m.Split.PGs, 2)
		m.Split3 = &nativeRBDJournalAlign{Header: header, Before: placeC, After: placeC, Commands: []string{}, Query: h.Placed.Third.Query, Polls: 1}
		r.Gate.LargeWrites, r.Gate.Connections, r.DialsTotal = 3, 3, n(3)
		if !fenced {
			return r
		}
		// Fenced: C's PG settled at the fenced epoch; entry 2 executed
		// before C's PG had that map, or refused by the OSD at it.
		h.Settled.Third.Query.Epoch, h.Settled.Third.Epoch = 31, 31
		if !admitted {
			h.Settled.Third.Query = queryC(h.Placed.Third.Query.LastUpdate)
			h.Settled.Third.Query.Epoch = 31
			o := p.Calls[2].Outcome
			o.Class, o.Error, o.ReplyCode, o.ReplyMapEpoch, o.OperationCode = "refused", "ceph: OSD result code -108", rbdOSDBlocklisted, 31, nil
		}
	}
	answered := "observe-answered"
	if fenced {
		answered = "observe-fenced"
		f := h.Fenced
		f.Fence.PGID, f.Fence.Ops = "4.0", only(f.Fence.Ops)
		f.Fence.Also = append(f.Fence.Also, struct {
			PGID  string `json:"pgid"`
			Epoch uint32 `json:"epoch"`
			State string `json:"state"`
		}{"4.1", 31, "active+clean"})
		m.ProbeA, m.ProbeB = "ceph-msgr-probe-a1a1a1a1-0", "ceph-msgr-probe-a1a1a1a1-3"
		m.SecondProbe = &rbdLockOwnerLossAttempt{Label: "stat_second", Invocations: 1, Class: "refused", Code: rbdOSDBlocklisted, ErrorCode: rbdOSDBlocklisted,
			Error: "ceph: OSD result code -108", ReplyTransaction: 14, ReplyMapEpoch: 31}
		m.SecondProbe.Submission.Transaction, m.SecondProbe.Submission.GlobalID, m.SecondProbe.Submission.MapEpoch = 14, r.SubjectGlobalID, 30
		// The two stats as the subject sent them: each to its own PG's
		// primary.
		for _, q := range []struct {
			label, object, pgid string
			primary             int32
			tid                 uint64
		}{{"stat_fenced", m.ProbeA, "4.0", 0, 13}, {"stat_second", m.ProbeB, "4.1", 1, 14}} {
			e := rbdWriteRequestEvidence{Label: q.label, Route: rbdRoute{Object: q.object, Pool: 4, PGID: q.pgid, Primary: q.primary, Epoch: 30}, Transaction: q.tid}
			e.Submission.Transaction = q.tid
			r.Requests = append(r.Requests, e)
			x := rbdLockOwnerLossAttempt{Label: "stat_control", Invocations: 1, Class: "refused", Code: -2, ErrorCode: -2, Error: "ceph: OSD result code -2",
				ReplyTransaction: q.tid - 12, ReplyMapEpoch: 31}
			x.Submission.Transaction, x.Submission.GlobalID, x.Submission.MapEpoch = q.tid-12, 4900, 30
			if f.Control == nil {
				f.Control = &rbdJournalFenceControl{GlobalID: 4900, AddressNonce: 77}
			}
			f.Control.Routes, f.Control.Stats = append(f.Control.Routes, e.Route), append(f.Control.Stats, x)
		}
		if three && admitted {
			return r
		}
	}
	locked := r.Views["observe-locked"]
	for _, name := range []string{answered, "replay"} {
		v := r.Views[name]
		v.ObjectSizes[2], v.ObjectSHA256[2] = locked.ObjectSizes[2], locked.ObjectSHA256[2]
	}
	replay := r.Views["replay"]
	r.ExpectedCommitAfter = []rbdJournalPosition{{1, 2, 1}, {0, 2, 0}, {3, 1, 3}, {2, 1, 2}}
	replay.ImageCommit = slices.Clone(r.ExpectedCommitAfter)
	replay.LastTag = rbdJournalLostAppendTag{3, true, 2, 1}
	replay.InspectTotal, replay.InspectOwned = n(4), []rbdJournalLostAppendEvent{rbdJournalEntryEvent(p.Calls[0].Entry), rbdJournalEntryEvent(p.Calls[1].Entry)}
	return r
}

// TestRBDJournalMultiPGClaims feeds the multi-PG claims contradictory
// records: each consistent sample passes at every stage, and each change
// fails at the stage named and not before it.
func TestRBDJournalMultiPGClaims(t *testing.T) {
	type sample struct{ erasure, fenced bool }
	judge := func(r *rbdJournalLostAppendRecord, full []string, stage string) []string {
		_, order := rbdJournalHeldPlan(r.Held.Mode)
		r.Order = slices.Clone(full[:min(len(full), slices.Index(order, stage)+1)])
		return rbdJournalLostAppendClaims(r, stage)
	}
	samples := []sample{{false, false}, {true, false}, {false, true}, {true, true}}
	for _, s := range samples {
		r := rbdJournalMultiPGSample(s.erasure, s.fenced)
		stages, _ := rbdJournalHeldPlan(r.Held.Mode)
		for _, stage := range stages {
			r := rbdJournalMultiPGSample(s.erasure, s.fenced)
			if problems := judge(r, r.Order, stage); len(problems) != 0 {
				t.Fatalf("consistent multi-PG record %+v refused at %s: %v", s, stage, problems)
			}
		}
	}
	type rec = rbdJournalLostAppendRecord
	m := func(r *rec) *rbdJournalMultiPG { return r.Held.Multi }
	cases := map[string]struct {
		fenced bool
		stage  string
		change func(*rec)
	}{
		"expired pause":           {false, "observe-answered", func(r *rec) { r.Held.Lease.Reason = "expired" }},
		"missing pause time":      {false, "observe-answered", func(r *rec) { r.Held.Lease.PausedAt = 0 }},
		"one PG":                  {false, "observe-held", func(r *rec) { m(r).Split2.After.PGID, r.Held.Placed.Second.PGID = "4.0", "4.0" }},
		"PG B led by PG A's OSD":  {false, "observe-held", func(r *rec) { m(r).SecondPrimary = 0 }},
		"both hash lists missing": {false, "observe-held", func(r *rec) { m(r).Split.Hashes, m(r).Hashes = nil, nil }},
		"setup hash differs":      {false, "observe-held", func(r *rec) { m(r).Split.Hashes[1] = 0x23 }},
		"setup split into one PG": {false, "observe-held", func(r *rec) { m(r).Split.PGs[1] = 0 }},
		"PG A apart from the header": {false, "observe-held", func(r *rec) {
			m(r).Align.After.ActingPrimary = 1
		}},
		"split without its override": {false, "observe-held", func(r *rec) { m(r).Split2.Before.ActingPrimary = 0 }},
		"entry 1 at PG A's primary": {false, "observe-held", func(r *rec) {
			r.Held.Held.Ops = append(r.Held.Held.Ops, r.Held.Held.Second.Ops...)
			r.Held.Held.Second.Ops = nil
		}},
		"entry 1 not held": {false, "observe-held", func(r *rec) { r.Held.Held.Second.Ops = nil }},
		"an extra subject op in PG B": {false, "observe-held", func(r *rec) {
			op := r.Held.Held.Second.Ops[0]
			op.Transaction = 99
			r.Held.Held.Second.Ops = append(r.Held.Held.Second.Ops, op)
		}},
		"PG B read from another OSD": {false, "observe-held", func(r *rec) { r.Held.Held.Second.OSD = 2 }},
		"PG B placed with ops":       {false, "observe-held", func(r *rec) { r.Held.Placed.Second.OSD = 1 }},
		"PG B held peer behind": {false, "observe-held", func(r *rec) {
			q := *r.Held.Held.Second.Query
			q.Peers = slices.Clone(q.Peers)
			q.Peers[0].LastUpdate = "29'40"
			r.Held.Held.Second.Query = &q
		}},
		"PG B up set differs": {false, "observe-held", func(r *rec) { r.Held.Placed.Second.Query.Up = []int32{2, 1, 0} }},
		"PG B primary shard wrong": {false, "observe-held", func(r *rec) {
			shard := int32(99)
			r.Held.Placed.Second.Query.Shard = &shard
		}},
		"PG B settled without peers": {false, "observe-answered", func(r *rec) { r.Held.Settled.Second.Query.Peers = nil }},
		"PG B settled peer behind": {false, "observe-answered", func(r *rec) {
			q := *r.Held.Settled.Second.Query
			q.Peers = slices.Clone(q.Peers)
			q.Peers[1].LastUpdate = "29'40"
			r.Held.Settled.Second.Query = &q
		}},
		"PG B settled in a new primary span": {false, "observe-answered", func(r *rec) { r.Held.Settled.Second.Query.SamePrimarySince = 20 }},
		"PG B moved while held":              {false, "observe-held", func(r *rec) { r.Held.Held.Second.Query.SameIntervalSince = 25 }},
		"PG B primary paused":                {false, "observe-held", func(r *rec) { r.Held.Replica, r.Held.Lease.Daemon = 1, "osd.1" }},
		"entries on one conn":                {false, "replay", func(r *rec) { m(r).Connections = []int{1, 1} }},
		"entry 1 answered twice":             {false, "observe-answered", func(r *rec) { r.Held.Pending.Calls[1].Outcome.CallerInvocations = 2 }},
		"entry 1 answered for entry 0's transaction": {false, "observe-answered", func(r *rec) {
			o := r.Held.Pending.Calls[1].Outcome
			o.Submission.Transaction, o.ReplyTransaction = 10, 10
		}},
		"PG B unchanged after": {false, "observe-answered", func(r *rec) { r.Held.Settled.Second.Query.LastUpdate = "29'40" }},
		"entry 1 absent after": {false, "observe-answered", func(r *rec) {
			v, locked := r.Views["observe-answered"], r.Views["observe-locked"]
			v.ObjectSizes[1], v.ObjectSHA256[1] = locked.ObjectSizes[1], locked.ObjectSHA256[1]
		}},
		"replay without entry 1": {false, "replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = v.InspectOwned[:1]
			*v.InspectTotal--
		}},
		"PG B behind the fence": {true, "refusal_recorded", func(r *rec) { r.Held.Fenced.Fence.Also[0].Epoch = 30 }},
		"PG B not fenced":       {true, "refusal_recorded", func(r *rec) { r.Held.Fenced.Fence.Also = nil }},
		// The behaviour of an owner whose connections had a nonce each: PG
		// B's stat admitted on B's connection.
		"PG B's stat admitted": {true, "observe-fenced", func(r *rec) {
			x := m(r).SecondProbe
			x.Code, x.ErrorCode = -2, -2
		}},
		"PG B's stat refused before the fence": {true, "observe-fenced", func(r *rec) { m(r).SecondProbe.ReplyMapEpoch = 30 }},
		"control missing":                      {true, "observe-fenced", func(r *rec) { r.Held.Fenced.Control = nil }},
		"control with the subject's nonce":     {true, "observe-fenced", func(r *rec) { r.Held.Fenced.Control.AddressNonce = r.SubjectAddressNonce }},
		"control refused in PG B": {true, "observe-fenced", func(r *rec) {
			x := &r.Held.Fenced.Control.Stats[1]
			x.Code, x.ErrorCode = rbdOSDBlocklisted, rbdOSDBlocklisted
		}},
		"control in PG A only": {true, "observe-fenced", func(r *rec) {
			c := r.Held.Fenced.Control
			c.Routes, c.Stats = c.Routes[:1], c.Stats[:1]
		}},
		"control by the observer": {true, "observe-fenced", func(r *rec) {
			c := r.Held.Fenced.Control
			c.GlobalID = r.ObserverGlobalID
			for i := range c.Stats {
				c.Stats[i].Submission.GlobalID = r.ObserverGlobalID
			}
		}},
		"control's stat sent as the subject": {true, "observe-fenced", func(r *rec) { r.Held.Fenced.Control.Stats[0].Submission.GlobalID = r.SubjectGlobalID }},
		"PG B's stat unknown": {true, "observe-fenced", func(r *rec) {
			x := m(r).SecondProbe
			x.Code, x.ErrorCode, x.UnknownOutcome, x.ReplyTransaction = 0, 0, true, 0
		}},
		"PG A's stat admitted": {true, "refusal_recorded", func(r *rec) {
			x := r.Held.Fenced.Refusal
			x.Class, x.Code, x.ErrorCode = "refused", -2, -2
		}},
		"PG A's stat sent to PG B": {true, "refusal_recorded", func(r *rec) {
			r.Requests[slices.IndexFunc(r.Requests, func(q rbdWriteRequestEvidence) bool { return q.Label == "stat_fenced" })].Route.PGID = "4.1"
		}},
		"PG B's stat sent to PG A's primary": {true, "observe-fenced", func(r *rec) {
			r.Requests[slices.IndexFunc(r.Requests, func(q rbdWriteRequestEvidence) bool { return q.Label == "stat_second" })].Route.Primary = 0
		}},
		"PG B's stat sent twice": {true, "observe-fenced", func(r *rec) {
			r.Requests = append(r.Requests, r.Requests[slices.IndexFunc(r.Requests, func(q rbdWriteRequestEvidence) bool { return q.Label == "stat_second" })])
		}},
		"one probe object": {true, "observe-fenced", func(r *rec) { m(r).ProbeB = m(r).ProbeA }},
	}
	for name, c := range cases {
		for _, erasure := range []bool{false, true} {
			r := rbdJournalMultiPGSample(erasure, c.fenced)
			stages, _ := rbdJournalHeldPlan(r.Held.Mode)
			at := slices.Index(stages, c.stage)
			if at < 0 {
				t.Fatalf("%s: unknown stage %s", name, c.stage)
			}
			for _, stage := range stages {
				r := rbdJournalMultiPGSample(erasure, c.fenced)
				c.change(r)
				problems := judge(r, slices.Clone(r.Order), stage)
				label := fmt.Sprintf("%s (erasure %v)", name, erasure)
				if before := slices.Index(stages, stage) < at; before && len(problems) != 0 {
					t.Errorf("%s: refused at %s, before %s: %v", label, stage, c.stage, problems)
				} else if !before && len(problems) == 0 {
					t.Errorf("%s: admitted at %s", label, stage)
				}
			}
		}
	}
}

// TestRBDJournalMultiPGThreeClaims feeds the three-PG claims contradictory
// records: each consistent sample passes at every stage, and each change
// fails at the stage named and not before it.
func TestRBDJournalMultiPGThreeClaims(t *testing.T) {
	judge := func(r *rbdJournalLostAppendRecord, full []string, stage string) []string {
		_, order := rbdJournalHeldPlan(r.Held.Mode)
		r.Order = slices.Clone(full[:min(len(full), slices.Index(order, stage)+1)])
		return rbdJournalLostAppendClaims(r, stage)
	}
	for _, erasure := range []bool{false, true} {
		r := rbdJournalMultiPGThreeSample(erasure)
		stages, _ := rbdJournalHeldPlan(r.Held.Mode)
		for _, stage := range stages {
			r := rbdJournalMultiPGThreeSample(erasure)
			if problems := judge(r, r.Order, stage); len(problems) != 0 {
				t.Fatalf("consistent three-PG record (erasure %v) refused at %s: %v", erasure, stage, problems)
			}
		}
	}
	type rec = rbdJournalLostAppendRecord
	m := func(r *rec) *rbdJournalMultiPG { return r.Held.Multi }
	cases := map[string]struct {
		stage  string
		change func(*rec)
	}{
		"PG C is PG B": {"observe-held", func(r *rec) { m(r).Split3.After.PGID, r.Held.Placed.Third.PGID = "4.1", "4.1" }},
		"two objects split": {"observe-held", func(r *rec) {
			m(r).Split.Objects, m(r).Split.Hashes, m(r).Split.PGs = m(r).Split.Objects[:2], m(r).Split.Hashes[:2], m(r).Split.PGs[:2]
		}},
		"split in two PGs":            {"observe-held", func(r *rec) { m(r).Split.PGs[2] = 1 }},
		"PG not the hash modulo four": {"observe-held", func(r *rec) { m(r).Split.Hashes[2], m(r).Hashes[2] = 0x33, 0x33 }},
		"PG C led by PG B's primary":  {"observe-held", func(r *rec) { m(r).ThirdPrimary = 1 }},
		"PG C not led by the paused":  {"observe-held", func(r *rec) { m(r).Split3.After.ActingPrimary = 0 }},
		"PG C override not recorded":  {"observe-held", func(r *rec) { m(r).Split3.Before.ActingPrimary = 0 }},
		"PG C override without cause": {"observe-held", func(r *rec) { m(r).Split3.Commands = []string{"osd primary-temp 4.2 2"} }},
		"paused primary queried": {"observe-held", func(r *rec) {
			q := *r.Held.Placed.Third.Query
			r.Held.Held.Third.Query = &q
		}},
		"paused primary's ops read":  {"observe-held", func(r *rec) { r.Held.Held.Third.OSD = 2 }},
		"paused primary marked down": {"observe-held", func(r *rec) { r.Held.Held.Third.Down = []int32{2} }},
		"PG C moved while held": {"observe-held", func(r *rec) {
			r.Held.Held.Third.Objects[0].Acting = []int32{0, 1, 2}
		}},
		"PG C read missing while held": {"observe-held", func(r *rec) { r.Held.Held.Third = nil }},
		"entry 2 listed by PG A's primary": {"observe-held", func(r *rec) {
			op := r.Held.Held.Ops[0]
			op.Transaction, op.Description = 12, strings.Replace(op.Description, "journal_data.3.ab.0", "journal_data.3.ab.2", 1)
			r.Held.Held.Ops = append(r.Held.Held.Ops, op)
		}},
		"another OSD paused":   {"observe-held", func(r *rec) { r.Held.Replica, r.Held.Lease.Daemon = 1, "osd.1" }},
		"C dialled as entry 0": {"replay", func(r *rec) { m(r).Connections[2] = 1 }},
		"four connections":     {"replay", func(r *rec) { *r.DialsTotal, r.Gate.Connections = 4, 4 }},
		"entry 2 answered before the resume": {"observe-answered", func(r *rec) {
			r.Held.Pending.Calls[2].Outcome.RecordedUTC = "2026-11-23T13:33:50Z"
		}},
		"entry 2 for entry 1's transaction": {"observe-answered", func(r *rec) {
			o := r.Held.Pending.Calls[2].Outcome
			o.Submission.Transaction, o.ReplyTransaction = 11, 11
		}},
		"entry 2 sent twice": {"observe-answered", func(r *rec) { r.Held.Pending.Calls[2].Outcome.CallerInvocations = 2 }},
		"entry 2 not answered": {"observe-answered", func(r *rec) {
			r.Held.Pending.Calls[2].Outcome.Class, r.Held.Pending.Calls[2].Outcome.ReplyTransaction = "uncertain", 0
		}},
		"PG C unchanged after": {"observe-answered", func(r *rec) { r.Held.Settled.Third.Query.LastUpdate = "29'40" }},
		"PG C settled in a new interval": {"observe-answered", func(r *rec) {
			r.Held.Settled.Third.Query.SameIntervalSince = 25
		}},
		"entry 2 absent after": {"observe-answered", func(r *rec) {
			v, locked := r.Views["observe-answered"], r.Views["observe-locked"]
			v.ObjectSizes[2], v.ObjectSHA256[2] = locked.ObjectSizes[2], locked.ObjectSHA256[2]
		}},
		"replay without entry 2": {"replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = v.InspectOwned[:2]
			*v.InspectTotal--
		}},
	}
	for name, c := range cases {
		for _, erasure := range []bool{false, true} {
			r := rbdJournalMultiPGThreeSample(erasure)
			stages, _ := rbdJournalHeldPlan(r.Held.Mode)
			at := slices.Index(stages, c.stage)
			if at < 0 {
				t.Fatalf("%s: unknown stage %s", name, c.stage)
			}
			for _, stage := range stages {
				r := rbdJournalMultiPGThreeSample(erasure)
				c.change(r)
				problems := judge(r, slices.Clone(r.Order), stage)
				label := fmt.Sprintf("%s (erasure %v)", name, erasure)
				if before := slices.Index(stages, stage) < at; before && len(problems) != 0 {
					t.Errorf("%s: refused at %s, before %s: %v", label, stage, c.stage, problems)
				} else if !before && len(problems) == 0 {
					t.Errorf("%s: admitted at %s", label, stage)
				}
			}
		}
	}
}

// TestRBDJournalMultiPGErasureReadHold admits, on the erasure-coded pool
// only, a primary that holds its append at "started" with no sub-write
// while it reads its partial stripe from the paused shard, in PG A, PG B
// or both, and refuses a sub-write started without its commit.
func TestRBDJournalMultiPGErasureReadHold(t *testing.T) {
	// readingIn holds a PG's append for its read: the op at "started" with
	// no sub-write, the primary's own last update still the placed one and
	// its peers at the version projected for the append, the query's epoch
	// 30 and the placed version plus one.
	readingIn := func(held, placed *nativeRBDJournalHeldRead) {
		op := &held.Ops[0]
		op.FlagPoint, op.Events = "started", append(slices.Clone(rbdJournalHeldPrePG), rbdJournalHeldInPG...)
		q := *held.Query
		q.LastUpdate = placed.Query.LastUpdate
		_, version, _ := rbdJournalEversion(q.LastUpdate)
		q.Peers = slices.Clone(q.Peers)
		for i := range q.Peers {
			q.Peers[i].LastUpdate = fmt.Sprintf("30'%d", version+1)
		}
		held.Query = &q
	}
	// peersAt sets every peer of a held read's query to one version.
	peersAt := func(held *nativeRBDJournalHeldRead, version string) {
		q := *held.Query
		q.Peers = slices.Clone(q.Peers)
		for i := range q.Peers {
			q.Peers[i].LastUpdate = version
		}
		held.Query = &q
	}
	half := func(held, placed *nativeRBDJournalHeldRead) {
		readingIn(held, placed)
		held.Ops[0].Events = append(held.Ops[0].Events, "sub_op_started")
	}
	pgA := func(r *rbdJournalLostAppendRecord) (*nativeRBDJournalHeldRead, *nativeRBDJournalHeldRead) {
		return r.Held.Held, r.Held.Placed
	}
	pgB := func(r *rbdJournalLostAppendRecord) (*nativeRBDJournalHeldRead, *nativeRBDJournalHeldRead) {
		return r.Held.Held.Second, r.Held.Placed.Second
	}
	samples := map[string]func(bool) *rbdJournalLostAppendRecord{
		"two PGs":   func(erasure bool) *rbdJournalLostAppendRecord { return rbdJournalMultiPGSample(erasure, false) },
		"fenced":    func(erasure bool) *rbdJournalLostAppendRecord { return rbdJournalMultiPGSample(erasure, true) },
		"three PGs": rbdJournalMultiPGThreeSample,
	}
	for name, sample := range samples {
		for _, change := range []struct {
			label string
			apply func(*rbdJournalLostAppendRecord)
			ok    bool
		}{
			{"PG A reading", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)) }, true},
			{"PG B reading", func(r *rbdJournalLostAppendRecord) { readingIn(pgB(r)) }, true},
			{"both reading", func(r *rbdJournalLostAppendRecord) {
				readingIn(pgA(r))
				readingIn(pgB(r))
			}, true},
			{"PG A sub-write uncommitted", func(r *rbdJournalLostAppendRecord) { half(pgA(r)) }, false},
			// A projection must be the PG's next version at an epoch between
			// the append's (30) and the query's (30): A's primary is at
			// 29'51, B's at 29'40.
			{"PG A reading, peers at 999'999", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)); peersAt(r.Held.Held, "999'999") }, false},
			{"PG A reading, peers at 30'1", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)); peersAt(r.Held.Held, "30'1") }, false},
			{"PG A reading, peers two versions on", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)); peersAt(r.Held.Held, "30'53") }, false},
			{"PG A reading, peers before the append's epoch", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)); peersAt(r.Held.Held, "29'52") }, false},
			{"PG A reading, peers past the query's epoch", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)); peersAt(r.Held.Held, "31'52") }, false},
			{"PG A reading, peers malformed", func(r *rbdJournalLostAppendRecord) { readingIn(pgA(r)); peersAt(r.Held.Held, "30'052") }, false},
			{"PG B reading, peers at 999'999", func(r *rbdJournalLostAppendRecord) { readingIn(pgB(r)); peersAt(r.Held.Held.Second, "999'999") }, false},
			{"PG B reading, peers at 30'1", func(r *rbdJournalLostAppendRecord) { readingIn(pgB(r)); peersAt(r.Held.Held.Second, "30'1") }, false},
			{"PG B reading, peers two versions on", func(r *rbdJournalLostAppendRecord) { readingIn(pgB(r)); peersAt(r.Held.Held.Second, "30'42") }, false},
			{"PG B reading, peers before the append's epoch", func(r *rbdJournalLostAppendRecord) { readingIn(pgB(r)); peersAt(r.Held.Held.Second, "29'41") }, false},
			{"PG B reading, peers past the query's epoch", func(r *rbdJournalLostAppendRecord) { readingIn(pgB(r)); peersAt(r.Held.Held.Second, "31'41") }, false},
			{"PG A reading, peers not projected", func(r *rbdJournalLostAppendRecord) {
				readingIn(pgA(r))
				q := *r.Held.Held.Query
				q.LastUpdate = r.Held.Held.Query.Peers[0].LastUpdate
				r.Held.Held.Query = &q
			}, false},
			{"PG B reading, one peer projected", func(r *rbdJournalLostAppendRecord) {
				readingIn(pgB(r))
				q := *r.Held.Held.Second.Query
				q.Peers = slices.Clone(q.Peers)
				q.Peers[0].LastUpdate = q.LastUpdate
				r.Held.Held.Second.Query = &q
			}, false},
		} {
			for _, erasure := range []bool{false, true} {
				r := sample(erasure)
				change.apply(r)
				// Judged at the last stage, every step completed.
				stages, _ := rbdJournalHeldPlan(r.Held.Mode)
				problems := rbdJournalLostAppendClaims(r, stages[len(stages)-1])
				if want := change.ok && erasure; want != (len(problems) == 0) {
					t.Errorf("%s, %s (erasure %v): admitted %v, want %v: %v", name, change.label, erasure, len(problems) == 0, want, problems)
				}
			}
		}
	}
}

// TestRBDJournalMultiPGThreeFencedClaims feeds the three-PG fenced claims
// contradictory records: the consistent sample passes at every stage, and
// each change fails at the stage named and not before it.
func TestRBDJournalMultiPGThreeFencedClaims(t *testing.T) {
	type rec = rbdJournalLostAppendRecord
	m := func(r *rec) *rbdJournalMultiPG { return r.Held.Multi }
	update := func(version string) func(*rec) {
		return func(r *rec) {
			q := r.Held.Settled.Third.Query
			q.LastUpdate = version
			for i := range q.Peers {
				q.Peers[i].LastUpdate = version
			}
		}
	}
	rbdJournalMultiPGCases(t, rbdJournalMultiPGThreeFencedSample, map[string]rbdJournalMultiPGCase{
		"PG C waited for by the fence": {"refusal_recorded", func(r *rec) {
			f := r.Held.Fenced.Fence
			f.Also = append(f.Also, f.Also[0])
			f.Also[1].PGID = "4.2"
		}},
		"PG A's stat admitted": {"refusal_recorded", func(r *rec) {
			x := r.Held.Fenced.Refusal
			x.Class, x.Code, x.ErrorCode = "refused", -2, -2
		}},
		"PG B's stat admitted": {"observe-fenced", func(r *rec) {
			x := m(r).SecondProbe
			x.Code, x.ErrorCode = -2, -2
		}},
		"control missing":                  {"observe-fenced", func(r *rec) { r.Held.Fenced.Control = nil }},
		"PG C settled before the fence":    {"observe-fenced", func(r *rec) { r.Held.Settled.Third.Query.Epoch = 30 }},
		"PG C settled without its query":   {"observe-fenced", func(r *rec) { r.Held.Settled.Third.Query = nil }},
		"PG C changed after refusal":       {"observe-fenced", update("30'45")},
		"entry 2 refused before the fence": {"observe-fenced", func(r *rec) { r.Held.Pending.Calls[2].Outcome.ReplyMapEpoch = 30 }},
		"entry 2 refused before the resume": {"observe-fenced", func(r *rec) {
			r.Held.Pending.Calls[2].Outcome.RecordedUTC = "2026-11-23T13:33:50Z"
		}},
		"entry 2 refused but applied": {"observe-fenced", func(r *rec) {
			v, c := r.Views["observe-fenced"], r.Held.Pending.Calls[2]
			v.ObjectSizes[2], v.ObjectSHA256[2] = c.BeforeSize+uint64(c.Entry.Length), c.AppliedSHA256
		}},
		"entry 2 listed by PG A's primary": {"observe-held", func(r *rec) {
			op := r.Held.Held.Ops[0]
			op.Transaction, op.Description = 12, strings.Replace(op.Description, "journal_data.3.ab.0", "journal_data.3.ab.2", 1)
			r.Held.Held.Ops = append(r.Held.Held.Ops, op)
		}},
		"replay with entry 2": {"replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = append(v.InspectOwned, rbdJournalEntryEvent(r.Held.Pending.Calls[2].Entry))
			*v.InspectTotal++
		}},
	})
	// Admitted by C's primary before its PG had the fenced map: applied,
	// answered at an earlier epoch, and replayed.
	rbdJournalMultiPGCases(t, rbdJournalMultiPGThreeFencedAdmittedSample, map[string]rbdJournalMultiPGCase{
		"PG C unchanged after execution":       {"observe-fenced", update("29'40")},
		"entry 2 executed at the fenced epoch": {"observe-fenced", func(r *rec) { r.Held.Pending.Calls[2].Outcome.ReplyMapEpoch = 31 }},
		"entry 2 answered at an older map":     {"observe-fenced", func(r *rec) { r.Held.Pending.Calls[2].Outcome.ReplyMapEpoch = 29 }},
		"entry 2 answered before the resume": {"observe-fenced", func(r *rec) {
			r.Held.Pending.Calls[2].Outcome.RecordedUTC = "2026-11-23T13:33:50Z"
		}},
		"entry 2 absent after": {"observe-fenced", func(r *rec) {
			v, locked := r.Views["observe-fenced"], r.Views["observe-locked"]
			v.ObjectSizes[2], v.ObjectSHA256[2] = locked.ObjectSizes[2], locked.ObjectSHA256[2]
		}},
		"replay without entry 2": {"replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = v.InspectOwned[:2]
			*v.InspectTotal--
		}},
	})
}

// TestRBDJournalMultiPGLockPausedClaims feeds the lock-paused claims
// contradictory records: the consistent sample passes at every stage, and
// each change fails at the stage named and not before it.
func TestRBDJournalMultiPGLockPausedClaims(t *testing.T) {
	type rec = rbdJournalLostAppendRecord
	m := func(r *rec) *rbdJournalMultiPG { return r.Held.Multi }
	rbdJournalMultiPGCases(t, rbdJournalMultiPGLockPausedSample, map[string]rbdJournalMultiPGCase{
		"paused primary queried": {"observe-held", func(r *rec) {
			q := *r.Held.Placed.Query
			r.Held.Held.Query = &q
		}},
		"paused primary's ops read": {"observe-held", func(r *rec) { r.Held.Held.OSD = 0 }},
		"entry 0 listed by the paused primary": {"observe-held", func(r *rec) {
			op := r.Held.Held.Second.Ops[0]
			op.OSD, op.Transaction, op.Description = 0, 10, strings.Replace(op.Description, "journal_data.3.ab.1", "journal_data.3.ab.0", 1)
			r.Held.Held.Ops = []nativeRBDJournalHeldOp{op}
		}},
		"the third OSD paused":             {"observe-held", func(r *rec) { r.Held.Replica, r.Held.Lease.Daemon = 2, "osd.2" }},
		"PG A's placement moved":           {"observe-held", func(r *rec) { r.Held.Held.Objects[0].ActingPrimary = 1 }},
		"PG A's OSDMap before the appends": {"observe-held", func(r *rec) { r.Held.Held.Epoch = 29 }},
		"entry 1 not held":                 {"observe-held", func(r *rec) { r.Held.Held.Second.Ops = nil }},
		"entry 0 answered before the resume": {"observe-answered", func(r *rec) {
			r.Held.Pending.Calls[0].Outcome.RecordedUTC = "2026-11-23T13:33:50Z"
		}},
		"entry 0 answered at an older map": {"observe-answered", func(r *rec) { r.Held.Pending.Calls[0].Outcome.ReplyMapEpoch = 29 }},
		"entry 0 sent twice":               {"observe-answered", func(r *rec) { r.Held.Pending.Calls[0].Outcome.CallerInvocations = 2 }},
		"entry 0 absent after": {"observe-answered", func(r *rec) {
			v, locked := r.Views["observe-answered"], r.Views["observe-locked"]
			v.ObjectSizes[0], v.ObjectSHA256[0] = locked.ObjectSizes[0], locked.ObjectSHA256[0]
		}},
		"entry 0 on another connection": {"replay", func(r *rec) { m(r).Connections[0] = 2 }},
		"replay without entry 0": {"replay", func(r *rec) {
			v := r.Views["replay"]
			v.InspectOwned = v.InspectOwned[1:]
			*v.InspectTotal--
		}},
	})
}

// rbdJournalMultiPGCase is one contradiction: the stage it must fail at,
// and the change.
type rbdJournalMultiPGCase struct {
	stage  string
	change func(*rbdJournalLostAppendRecord)
}

// rbdJournalMultiPGCases judges a consistent sample at every stage, then
// each case: refused from its stage on and not before.
func rbdJournalMultiPGCases(t *testing.T, sample func() *rbdJournalLostAppendRecord, cases map[string]rbdJournalMultiPGCase) {
	t.Helper()
	judge := func(r *rbdJournalLostAppendRecord, full []string, stage string) []string {
		_, order := rbdJournalHeldPlan(r.Held.Mode)
		r.Order = slices.Clone(full[:min(len(full), slices.Index(order, stage)+1)])
		return rbdJournalLostAppendClaims(r, stage)
	}
	stages, _ := rbdJournalHeldPlan(sample().Held.Mode)
	for _, stage := range stages {
		r := sample()
		if problems := judge(r, r.Order, stage); len(problems) != 0 {
			t.Fatalf("consistent %s record refused at %s: %v", r.Held.Mode, stage, problems)
		}
	}
	for name, c := range cases {
		at := slices.Index(stages, c.stage)
		if at < 0 {
			t.Fatalf("%s: unknown stage %s", name, c.stage)
		}
		for _, stage := range stages {
			r := sample()
			c.change(r)
			problems := judge(r, slices.Clone(r.Order), stage)
			if before := slices.Index(stages, stage) < at; before && len(problems) != 0 {
				t.Errorf("%s: refused at %s, before %s: %v", name, stage, c.stage, problems)
			} else if !before && len(problems) == 0 {
				t.Errorf("%s: admitted at %s", name, stage)
			}
		}
	}
}
