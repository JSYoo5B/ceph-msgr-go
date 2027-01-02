package integration_test

import (
	"slices"
	"testing"
)

func TestCopyFromPrimaryChangeJudgements(t *testing.T) {
	const gid, inc = 4641, 33
	route := osdFixtureOracle{Up: []int32{1, 0, 2}, Acting: []int32{1, 0, 2}, Replicas: 3, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: -1, Epoch: 30, PGID: "4.0", RawPGID: "4.d6c2a1e7", Address: "v2:192.0.2.11:6800/1"}
	at := route
	at.Epoch = 31
	held := opsInFlightSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.0", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.0", Epoch: 30, FlagPoint: "started", Events: []string{"reached_pg", "started"}}}}
	read := objecterRequestsSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.0",
		Ops: []objecterRequestsOp{{TID: 9, PG: "3.0", OSD: 2, Paused: true, OSDOps: []string{"copy-get max 8388608 in=35b"}, CopyGetMax: []uint64{8388608}}}}
	if op, got, err := checkCopyHeld(held, read, route, gid, inc); err != nil || op.TID != 5 || got.TID != 9 {
		t.Fatal("held copy refused:", err)
	}
	legacy := held
	legacy.Ops = []opsInFlightOp{held.Ops[0]}
	legacy.Ops[0].PGID = route.RawPGID
	if _, _, err := checkCopyHeld(legacy, read, route, gid, inc); err != nil {
		t.Fatal("held copy under its raw PG refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot, *objecterRequestsSnapshot){
		"op tracker incomplete": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Complete = false },
		"objecter failure":      func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Failures = []string{"x"} },
		"brackets differ":       func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.After.Epoch = 32 },
		"other placement":       func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Before.ID, r.After.ID = 2, 2 },
		"behind the route":      func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Before.Epoch, o.After.Epoch = 29, 29 },
		"another OSD answered":  func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.OSD = 2 },
		"another PG":            func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.PGID = "4.1" },
		"no client op":          func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops = nil },
		"two client ops":        func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops = append(o.Ops, o.Ops[0]) },
		"another incarnation":   func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Client = "client.4641.34" },
		"op of another PG":      func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].PGID = "4.1" },
		"op at another epoch":   func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].Epoch = 31 },
		"op identity differs":   func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].Reqid = "client.4641.33:6" },
		"no source read":        func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops = nil },
		"two source reads":      func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops = append(r.Ops, r.Ops[0]) },
		"source read sent": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) {
			r.Ops[0].Paused, r.Ops[0].Attempts = false, 1
		},
		"source read sent once and paused again": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) {
			r.Ops[0].Paused, r.Ops[0].Attempts = true, 1
		},
		"source read not copy-get": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) {
			r.Ops[0].OSDOps, r.Ops[0].CopyGetMax = []string{"read 0~10"}, nil
		},
		"source read with a prefix": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) {
			r.Ops[0].OSDOps = []string{"assert-version v3", "copy-get max 1"}
		},
		"absence claimed": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.AbsenceEstablished = true },
	} {
		o, r := held, read
		o.Ops, r.Ops = slices.Clone(held.Ops), slices.Clone(read.Ops)
		edit(&o, &r)
		if _, _, err := checkCopyHeld(o, r, route, gid, inc); err == nil {
			t.Error("barrier accepted:", name)
		}
	}

	moved := route
	moved.Epoch, moved.ID, moved.PrimaryID, moved.Up, moved.Acting, moved.PGTemp = 33, 0, 0, []int32{0, 2}, []int32{0, 2, 1}, true
	if err := checkPrimaryMoved(route, moved); err != nil {
		t.Fatal("moved primary refused:", err)
	}
	for name, edit := range map[string]func(*osdFixtureOracle){
		"same epoch":         func(p *osdFixtureOracle) { p.Epoch = 30 },
		"same primary":       func(p *osdFixtureOracle) { p.ID, p.PrimaryID = 1, 1 },
		"former still up":    func(p *osdFixtureOracle) { p.Up = []int32{0, 1} },
		"another PG":         func(p *osdFixtureOracle) { p.PGID = "4.1" },
		"not acting primary": func(p *osdFixtureOracle) { p.PrimaryID = 2 },
		"no primary":         func(p *osdFixtureOracle) { p.ID, p.PrimaryID = -1, -1 },
	} {
		p := moved
		p.Up = slices.Clone(moved.Up)
		edit(&p)
		if checkPrimaryMoved(route, p) == nil {
			t.Error("moved primary accepted:", name)
		}
	}

	returned := route
	returned.Epoch = 36
	if err := checkPrimaryReturned(route, returned); err != nil {
		t.Fatal("returned primary refused:", err)
	}
	for name, edit := range map[string]func(*osdFixtureOracle){
		"replacement still primary": func(p *osdFixtureOracle) { *p = moved; p.Epoch = 36 },
		"replacement leads clean": func(p *osdFixtureOracle) {
			p.ID, p.PrimaryID, p.Up, p.Acting = 0, 0, []int32{0, 1, 2}, []int32{0, 1, 2}
		},
		"pg_temp left":    func(p *osdFixtureOracle) { p.PGTemp = true },
		"acting differs":  func(p *osdFixtureOracle) { p.Acting = []int32{1, 2, 0} },
		"not newer":       func(p *osdFixtureOracle) { p.Epoch = route.Epoch },
		"another PG":      func(p *osdFixtureOracle) { p.PGID = "4.1" },
		"another address": func(p *osdFixtureOracle) { p.Address = "v2:192.0.2.12:6800/1" },
	} {
		p := returned
		p.Up, p.Acting = slices.Clone(returned.Up), slices.Clone(returned.Acting)
		edit(&p)
		if checkPrimaryReturned(route, p) == nil {
			t.Error("returned primary accepted:", name)
		}
	}

	const former = 1
	dropped := opsInFlightSnapshot{Complete: true, Before: moved, After: moved, OSD: former, PGID: "4.0", Client: "client.4641.33"}
	gone := objecterRequestsSnapshot{Complete: true, Before: moved, After: moved, OSD: former, PGID: "4.0"}
	if err := checkCopyDropped(dropped, gone, former); err != nil {
		t.Fatal("dropped copy refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot, *objecterRequestsSnapshot){
		"incomplete":           func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Complete = false },
		"objecter failure":     func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Failures = []string{"x"} },
		"asked the new":        func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.OSD = 0 },
		"former still primary": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Before.ID = former },
		"client op left":       func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops = held.Ops },
		"source read left":     func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops = read.Ops },
	} {
		o, r := dropped, gone
		edit(&o, &r)
		if checkCopyDropped(o, r, former) == nil {
			t.Error("dropped copy accepted:", name)
		}
	}
}
