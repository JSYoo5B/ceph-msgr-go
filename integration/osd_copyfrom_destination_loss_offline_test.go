package integration_test

import (
	"slices"
	"testing"
)

func TestCopyFromDestinationLossJudgements(t *testing.T) {
	const gid, inc = 4641, 33
	route := osdFixtureOracle{Up: []int32{1, 0, 2}, Acting: []int32{1, 0, 2}, Replicas: 3, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: -1, Epoch: 30, PGID: "4.0", RawPGID: "4.d6c2a1e7", Address: "v2:192.0.2.11:6800/1"}
	at := route
	at.Epoch = 31
	events := []string{"initiated", "header_read", "throttled", "all_read", "dispatched", "queued_for_pg", "reached_pg", "started", "waiting for subops from 0,2", "op_commit", "sub_op_commit_rec"}
	staged := opsInFlightSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.0", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.0", Epoch: 30, FlagPoint: "waiting for sub ops", Events: events}}}
	idle := objecterRequestsSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.0"}
	if op, err := checkCopyStaged(staged, idle, route, gid, inc, 1); err != nil || op.TID != 5 {
		t.Fatal("staged copy with one replica commit refused:", err)
	}
	primaryOnly := staged
	primaryOnly.Ops = []opsInFlightOp{staged.Ops[0]}
	primaryOnly.Ops[0].Events = events[:len(events)-1]
	if _, err := checkCopyStaged(primaryOnly, idle, route, gid, inc, 0); err != nil {
		t.Fatal("staged copy without replica commits refused:", err)
	}
	if _, err := checkCopyStaged(primaryOnly, idle, route, gid, inc, 1); err == nil {
		t.Error("a missing replica commit accepted")
	}
	if _, err := checkCopyStaged(staged, idle, route, gid, inc, 0); err == nil {
		t.Error("an unexpected replica commit accepted")
	}
	edited := func(edit func([]string) []string) []string { return edit(slices.Clone(events)) }
	for name, edit := range map[string]func(*opsInFlightSnapshot, *objecterRequestsSnapshot){
		"incomplete":           func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Complete = false },
		"objecter failure":     func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Failures = []string{"x"} },
		"brackets differ":      func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.After.Epoch = 32 },
		"another OSD answered": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.OSD = 2 },
		"another incarnation":  func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Client = "client.4641.34" },
		"op at another epoch":  func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].Epoch = 31 },
		"absence claimed":      func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.AbsenceEstablished = true },
		"source read pending": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) {
			r.Ops = []objecterRequestsOp{{TID: 9, OSDOps: []string{"copy-get max 8388608 in=29b"}}}
		},
		"still started": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].FlagPoint = "started" },
		"reply sent": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].FlagPoint = "commit sent; apply or cleanup"
		},
		"commit_sent event": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = append(o.Ops[0].Events, "commit_sent")
		},
		"no sub-ops sent": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { return slices.Delete(e, 8, 9) })
		},
		"other replicas": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { e[8] = "waiting for subops from 0"; return e })
		},
		"unsorted replicas": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { e[8] = "waiting for subops from 2,0"; return e })
		},
		"sub-ops sent twice": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { return slices.Insert(e, 9, e[8]) })
		},
		"no local commit": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { return slices.Delete(e, 9, 10) })
		},
		"local commit twice": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { return slices.Insert(e, 9, "op_commit") })
		},
		"local commit too soon": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { e[8], e[9] = e[9], e[8]; return e })
		},
		"replica commit before the sub-ops": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = edited(func(e []string) []string { return append(append(e[:8:8], "sub_op_commit_rec"), e[8:10]...) })
		},
		"two replica commits": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = append(o.Ops[0].Events, "sub_op_commit_rec")
		},
	} {
		o, r := staged, idle
		o.Ops = slices.Clone(staged.Ops)
		o.Ops[0].Events = slices.Clone(events)
		edit(&o, &r)
		if _, err := checkCopyStaged(o, r, route, gid, inc, 1); err == nil {
			t.Error("staged barrier accepted:", name)
		}
	}

	for _, tc := range []struct {
		acting          []int32
		primary, source int32
		commits         int
		want            []int32
		refused         bool
	}{
		{acting: []int32{1, 0, 2}, primary: 1, source: 1, commits: 0, want: []int32{0, 2}, refused: false},
		{acting: []int32{1, 0, 2}, primary: 1, source: 0, commits: 0, want: nil, refused: true},
		{acting: []int32{1, 0, 2}, primary: 1, source: 0, commits: 1, want: []int32{2}, refused: false},
		{acting: []int32{1, 0, 2}, primary: 1, source: 2, commits: 1, want: []int32{0}, refused: false},
		{acting: []int32{1, 0, 2}, primary: 1, source: 1, commits: 1, want: []int32{0}, refused: false},
		{acting: []int32{1, 0}, primary: 1, source: 1, commits: 1, want: nil, refused: true},
		{acting: []int32{0, 2, 3}, primary: 1, source: 1, commits: 1, want: nil, refused: true},
	} {
		got, err := copyLossFrozen(tc.acting, tc.primary, tc.source, tc.commits)
		if (err != nil) != tc.refused || !slices.Equal(got, tc.want) {
			t.Errorf("copyLossFrozen(%v, %d, %d, %d) = %v, %v; want %v refused %t", tc.acting, tc.primary, tc.source, tc.commits, got, err, tc.want, tc.refused)
		}
	}

	attr := func(name string, value byte) []nativeXattrEntry {
		return []nativeXattrEntry{{Name: []byte(name), Value: []byte{value}}}
	}
	seed := nativeXattrSnapshot{Version: 2, Seconds: 1700000001, Data: []byte("seed"), Attributes: attr("seed-attr", 7)}
	src1 := nativeXattrSnapshot{Version: 1, Seconds: 1700009000, Data: []byte("first"), Attributes: attr("copy-primary-attr", 5)}
	src2 := nativeXattrSnapshot{Version: 3, Seconds: 1700009200, Data: []byte("second"), Attributes: attr("copy-primary-attr", 6)}
	in := copyLossInputs{commits: 0, op: "replace", object: "4:e7854363:::dst:head", seeded: seed, firstSource: src1, secondSource: src2, firstUser: 1, secondUser: 3}
	zero, one := 0, uint64(1)
	copyAt := func(version string) []pgHistoryLocation {
		return []pgHistoryLocation{{Tier: "log", Index: 4, Version: version, Op: "replace", Object: in.object, ReturnCode: &zero}}
	}
	extraAt := func(version string, user uint64) []pgHistoryLocation {
		return []pgHistoryLocation{{Tier: "extra_reqids", Index: 4, ExtraIndex: &zero, Version: version, Op: "replace", Object: in.object, UserVersion: &user}}
	}
	if survived, version, err := judgeCopyLoss(in, src1, copyAt("28'3"), extraAt("28'3", 1)); err != nil || !survived || version != "28'3" {
		t.Fatal("surviving copy refused:", survived, version, err)
	}
	if survived, _, err := judgeCopyLoss(in, seed, nil, nil); err != nil || survived {
		t.Fatal("kept seed refused:", survived, err)
	}
	committed := in
	committed.commits = 1
	if _, _, err := judgeCopyLoss(committed, seed, nil, nil); err == nil {
		t.Error("a kept seed accepted after a replica commit")
	}
	older := in
	older.op = "modify"
	if _, _, err := judgeCopyLoss(older, src1, copyAt("28'3"), extraAt("28'3", 1)); err == nil {
		t.Error("a replace accepted where the release logs a modify")
	}
	partial := src1
	partial.Attributes = nil
	newer := src1
	newer.Version = 2
	touched := src1
	touched.Nanos = 1
	for name, c := range map[string]struct {
		native      nativeXattrSnapshot
		copy, first []pgHistoryLocation
	}{
		"copy without its xattr":    {native: partial, copy: copyAt("28'3"), first: extraAt("28'3", 1)},
		"copy at another version":   {native: newer, copy: copyAt("28'3"), first: extraAt("28'3", 1)},
		"copy with another mtime":   {native: touched, copy: copyAt("28'3"), first: extraAt("28'3", 1)},
		"copy not in the log":       {native: src1, copy: nil, first: nil},
		"copy twice in the log":     {native: src1, copy: append(copyAt("28'3"), copyAt("28'4")...), first: extraAt("28'3", 1)},
		"copy bound to nothing":     {native: src1, copy: copyAt("28'3"), first: nil},
		"copy bound elsewhere":      {native: src1, copy: copyAt("28'3"), first: extraAt("28'4", 1)},
		"copy of another version":   {native: src1, copy: copyAt("28'3"), first: extraAt("28'3", 3)},
		"seed with the copy logged": {native: seed, copy: copyAt("28'3"), first: nil},
		"seed with the write bound": {native: seed, copy: nil, first: extraAt("28'3", 1)},
		"neither seed nor copy":     {native: src2, copy: nil, first: nil},
		"absent destination":        {native: nativeXattrSnapshot{Code: -2}, copy: nil, first: nil},
	} {
		if _, _, err := judgeCopyLoss(in, c.native, c.copy, c.first); err == nil {
			t.Error("post-loss state accepted:", name)
		}
	}

	if want, err := judgeCopyResubmission(in, true, "28'3", src1, src1, 1, "28'3"); err != nil || want.op != in.op || want.version != "28'3" || want.sourceUserVersion != one {
		t.Fatal("answer from the log refused:", want, err)
	}
	executed := src2
	if want, err := judgeCopyResubmission(in, false, "", seed, executed, 3, "40'2"); err != nil || want.op != in.op || want.version != "40'2" || want.sourceUserVersion != 3 {
		t.Fatal("single execution refused:", want, err)
	}
	for name, c := range map[string]struct {
		survived      bool
		before, after nativeXattrSnapshot
		user          uint64
		replay        string
	}{
		"survived but executed again":  {survived: true, before: src1, after: src2, user: 3, replay: "40'2"},
		"survived, another replay":     {survived: true, before: src1, after: src1, user: 1, replay: "40'2"},
		"survived, another user":       {survived: true, before: src1, after: src1, user: 3, replay: "28'3"},
		"seed kept, nothing executed":  {survived: false, before: seed, after: seed, user: 2, replay: "28'3"},
		"seed kept, first source":      {survived: false, before: seed, after: src1, user: 1, replay: "40'2"},
		"seed kept, reply version off": {survived: false, before: seed, after: src2, user: 1, replay: "40'2"},
	} {
		if _, err := judgeCopyResubmission(in, c.survived, "28'3", c.before, c.after, c.user, c.replay); err == nil {
			t.Error("resubmission accepted:", name)
		}
	}

	restarted := route
	restarted.Epoch, restarted.Address = 40, "v2:192.0.2.11:6800/99"
	if err := checkPrimaryRestarted(route, restarted); err != nil {
		t.Fatal("restarted primary refused:", err)
	}
	if checkPrimaryReturned(route, restarted) == nil {
		t.Error("the strict return check accepted a new address")
	}
	for name, edit := range map[string]func(*osdFixtureOracle){
		"no address":      func(p *osdFixtureOracle) { p.Address = "" },
		"another primary": func(p *osdFixtureOracle) { p.ID, p.PrimaryID = 0, 0 },
		"pg_temp left":    func(p *osdFixtureOracle) { p.PGTemp = true },
		"acting differs":  func(p *osdFixtureOracle) { p.Acting = []int32{1, 2, 0} },
		"not newer":       func(p *osdFixtureOracle) { p.Epoch = route.Epoch },
	} {
		p := restarted
		p.Acting = slices.Clone(restarted.Acting)
		edit(&p)
		if checkPrimaryRestarted(route, p) == nil {
			t.Error("restarted primary accepted:", name)
		}
	}
}
