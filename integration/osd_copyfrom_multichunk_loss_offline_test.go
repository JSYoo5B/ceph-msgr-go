package integration_test

import (
	"slices"
	"testing"
)

func TestCopyFromMultiChunkLossJudgements(t *testing.T) {
	const gid, inc, writeInc = 4641, 33, 31
	route := osdFixtureOracle{Up: []int32{1, 0, 2}, Acting: []int32{1, 0, 2}, Replicas: 3, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: -1, Epoch: 30, PGID: "4.3", RawPGID: "4.d6c2a1e3", Address: "v2:192.0.2.11:6800/1"}
	source := osdFixtureOracle{Up: []int32{0, 2, 1}, Acting: []int32{0, 2, 1}, Replicas: 3, Pool: 3, Name: "src", ID: 0, PrimaryID: 0, Shard: -1, Epoch: 30, PGID: "3.5", RawPGID: "3.6a0b33c5", Address: "v2:192.0.2.10:6800/1"}
	at := route
	at.Epoch = 31

	temp := "#-6:c7a5d36b:::temp_4.3_0_4123_1:head#"
	listing := copyStagingSnapshot{OSD: 2, PGID: "4.3", Shard: -1, Collection: "4.3_head", Max: 4096, Objects: 3, Complete: true, Temp: []string{temp}}
	if got, err := checkCopyTemp(listing, 2, route, 1); err != nil || got != temp {
		t.Fatal("staged temporary refused:", got, err)
	}
	empty := listing
	empty.Temp, empty.Objects = nil, 2
	if _, err := checkCopyTemp(empty, 2, route, 0); err != nil {
		t.Fatal("empty staging refused:", err)
	}
	// The scrub-error stores of the PG are not staging objects.
	scrubbed := listing
	scrubbed.Temp = []string{"#-6:e0000000:::deep_scrub_4.3:head#", temp, "#-6:e0000000:::scrub_4.3:head#"}
	if got, err := checkCopyTemp(scrubbed, 2, route, 1); err != nil || got != temp {
		t.Fatal("staging beside the scrub stores refused:", got, err)
	}
	scrubbed.Temp = scrubbed.Temp[:1]
	if _, err := checkCopyTemp(scrubbed, 2, route, 0); err != nil {
		t.Fatal("a scrub store counted as staging:", err)
	}
	for name, edit := range map[string]func(*copyStagingSnapshot) (int32, int){
		"missing temporary":     func(s *copyStagingSnapshot) (int32, int) { s.Temp = nil; return 2, 1 },
		"temporary left":        func(*copyStagingSnapshot) (int32, int) { return 2, 0 },
		"two temporaries":       func(s *copyStagingSnapshot) (int32, int) { s.Temp = []string{temp, temp}; return 2, 1 },
		"incomplete":            func(s *copyStagingSnapshot) (int32, int) { s.Complete = false; return 2, 1 },
		"failure":               func(s *copyStagingSnapshot) (int32, int) { s.Failures = []string{"x"}; return 2, 1 },
		"another OSD":           func(*copyStagingSnapshot) (int32, int) { return 1, 1 },
		"another PG":            func(s *copyStagingSnapshot) (int32, int) { s.PGID = "4.4"; return 2, 1 },
		"another collection":    func(s *copyStagingSnapshot) (int32, int) { s.Collection = "4.3s0_head"; return 2, 1 },
		"a shard's listing":     func(s *copyStagingSnapshot) (int32, int) { s.Shard = 0; return 2, 1 },
		"not in the acting set": func(*copyStagingSnapshot) (int32, int) { return 3, 1 },
		"empty listing":         func(s *copyStagingSnapshot) (int32, int) { s.Objects = 0; return 2, 1 },
		"listing at its bound":  func(s *copyStagingSnapshot) (int32, int) { s.Objects = 4096; return 2, 1 },
		"other pool temporary": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-5:c7a5d36b:::temp_4.3_0_4123_1:head#"}
			return 2, 1
		},
		"replica-made temporary": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-6:c7a5d36b:::temp_4.3_1_4123_1:head#"}
			return 2, 1
		},
		"recovery temporary": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-6:c7a5d36b:::temp_recovering_4.3_30'2_5_head:head#"}
			return 2, 1
		},
		"other PG's temporary": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-6:c7a5d36b:::temp_4.30_0_4123_1:head#"}
			return 2, 1
		},
		"only a scrub store": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-6:e0000000:::deep_scrub_4.3:head#"}
			return 2, 1
		},
		"another PG's scrub store": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-6:e0000000:::scrub_4.30:head#"}
			return 2, 0
		},
		"another scrub-like name": func(s *copyStagingSnapshot) (int32, int) {
			s.Temp = []string{"#-6:e0000000:::deep_scrub_4.3_x:head#"}
			return 2, 0
		},
	} {
		s := listing
		osdID, want := edit(&s)
		if _, err := checkCopyTemp(s, osdID, route, want); err == nil {
			t.Error("staging accepted:", name)
		}
	}
	// An erasure-coded PG: osd.0 holds shard 1 of a PG whose primary osd.1
	// holds shard 0 and named the temporary object after 4.3s0.
	ec := route
	ec.PoolType, ec.Shard, ec.Up, ec.Acting = 3, 0, []int32{1, 0, 2, 3}, []int32{1, 0, 2, 3}
	if shard, err := copyStagingShard(ec, 0); err != nil || shard != 1 {
		t.Fatal("EC shard of osd.0 misjudged:", shard, err)
	}
	if shard, err := copyStagingShard(route, 0); err != nil || shard != -1 {
		t.Fatal("replicated shard misjudged:", shard, err)
	}
	ecTemp := "1#-6:c7a5d36b:::temp_4.3s0_0_4123_1:head#"
	shardListing := copyStagingSnapshot{OSD: 0, PGID: "4.3", Shard: 1, Collection: "4.3s1_head", Max: 4096, Objects: 3, Complete: true, Temp: []string{ecTemp}}
	if got, err := checkCopyTemp(shardListing, 0, ec, 1); err != nil || got != ecTemp[1:] {
		t.Fatal("staged EC temporary refused:", got, err)
	}
	// A shard's scrub stores are named after that shard of the PG.
	scrubShard := shardListing
	scrubShard.Temp = []string{"1#-6:e0000000:::deep_scrub_4.3s1:head#"}
	if _, err := checkCopyTemp(scrubShard, 0, ec, 0); err != nil {
		t.Fatal("the shard's own scrub store refused:", err)
	}
	scrubShard.Temp = []string{"1#-6:e0000000:::deep_scrub_4.3s0:head#"}
	if _, err := checkCopyTemp(scrubShard, 0, ec, 0); err == nil {
		t.Error("another shard's scrub store accepted on osd.0")
	}
	for name, edit := range map[string]func(*copyStagingSnapshot, *osdFixtureOracle) int32{
		"the replicated listing": func(s *copyStagingSnapshot, _ *osdFixtureOracle) int32 {
			s.Shard, s.Collection = -1, "4.3_head"
			return 0
		},
		"another shard": func(s *copyStagingSnapshot, _ *osdFixtureOracle) int32 {
			s.Shard, s.Collection = 2, "4.3s2_head"
			return 0
		},
		"another shard's entry": func(s *copyStagingSnapshot, _ *osdFixtureOracle) int32 { s.Temp = []string{"2" + ecTemp[1:]}; return 0 },
		"another primary shard": func(s *copyStagingSnapshot, _ *osdFixtureOracle) int32 {
			s.Temp = []string{"1#-6:c7a5d36b:::temp_4.3s1_0_4123_1:head#"}
			return 0
		},
		"an unsharded temporary": func(s *copyStagingSnapshot, _ *osdFixtureOracle) int32 {
			s.Temp = []string{"1#-6:c7a5d36b:::temp_4.3_0_4123_1:head#"}
			return 0
		},
		"a rollback generation":    func(s *copyStagingSnapshot, _ *osdFixtureOracle) int32 { s.Temp = []string{ecTemp + "1a"}; return 0 },
		"the shard of another OSD": func(*copyStagingSnapshot, *osdFixtureOracle) int32 { return 2 },
		"a pg_temp":                func(_ *copyStagingSnapshot, r *osdFixtureOracle) int32 { r.PGTemp = true; return 0 },
		"not acting":               func(_ *copyStagingSnapshot, r *osdFixtureOracle) int32 { r.Acting = []int32{1, 4, 2, 3}; return 0 },
	} {
		s, r := shardListing, ec
		r.Acting = slices.Clone(ec.Acting)
		osdID := edit(&s, &r)
		if _, err := checkCopyTemp(s, osdID, r, 1); err == nil {
			t.Error("EC staging accepted:", name)
		}
	}

	writing := opsInFlightSnapshot{Complete: true, Before: source, After: source, OSD: 0, PGID: "3.5", Client: "client.4641.31",
		Ops: []opsInFlightOp{{Reqid: "client.4641.31:7", TID: 7, PGID: "3.5", Epoch: 30, FlagPoint: "waiting for sub ops", Events: []string{"started", "waiting for subops from 1,2", "op_commit", "sub_op_commit_rec"}}}}
	if op, err := checkSourceWriteHeld(writing, source, gid, writeInc); err != nil || op.TID != 7 {
		t.Fatal("held source write refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot){
		"incomplete":       func(o *opsInFlightSnapshot) { o.Complete = false },
		"brackets differ":  func(o *opsInFlightSnapshot) { o.After.ID = 2 },
		"another OSD":      func(o *opsInFlightSnapshot) { o.OSD = 2 },
		"another PG":       func(o *opsInFlightSnapshot) { o.PGID = "3.6" },
		"another client":   func(o *opsInFlightSnapshot) { o.Client = "client.4641.33" },
		"no write":         func(o *opsInFlightSnapshot) { o.Ops = nil },
		"two writes":       func(o *opsInFlightSnapshot) { o.Ops = append(o.Ops, o.Ops[0]) },
		"not yet issued":   func(o *opsInFlightSnapshot) { o.Ops[0].FlagPoint = "started" },
		"answered":         func(o *opsInFlightSnapshot) { o.Ops[0].Events = append(o.Ops[0].Events, "commit_sent") },
		"write of another": func(o *opsInFlightSnapshot) { o.Ops[0].PGID = "4.3" },
		"absence claimed":  func(o *opsInFlightSnapshot) { o.AbsenceEstablished = true },
	} {
		o := writing
		o.Ops = slices.Clone(writing.Ops)
		o.Ops[0].Events = slices.Clone(writing.Ops[0].Events)
		edit(&o)
		if _, err := checkSourceWriteHeld(o, source, gid, writeInc); err == nil {
			t.Error("held source write accepted:", name)
		}
	}

	// The data-only source's second copy-get continues the data with an
	// empty OMAP position, as the first starts with one: both print in=29b.
	first := []string{"copy-get max 32768 in=29b"}
	later := []string{"assert-version v5", "copy-get max 32768 in=29b"}
	if !copyFirstChunk(first, multiChunkLimit, 0) || copyFirstChunk(later, multiChunkLimit, 0) || !copyLaterChunk(later, multiChunkLimit, 5, 0) || copyLaterChunk(later, multiChunkLimit, 4, 0) || copyLaterChunk(first, multiChunkLimit, 5, 0) ||
		copyFirstChunk([]string{"copy-get max 8388608 in=29b"}, multiChunkLimit, 0) || copyLaterChunk([]string{"assert-version v5", "copy-get max 65536 in=29b"}, multiChunkLimit, 5, 0) {
		t.Fatal("copy-get shapes misjudged")
	}
	// The cursor is judged by its exact printed length, never by a prefix.
	for name, ops := range map[string][]string{
		"an OMAP position":    {"copy-get max 32768 in=40b"},
		"a shorter cursor":    {"copy-get max 32768 in=28b"},
		"no cursor":           {"copy-get max 32768"},
		"an output":           {"copy-get max 32768 in=29b out=12b"},
		"a suffix":            {"copy-get max 32768 in=29bx"},
		"a prefix match only": {"copy-get max 32768 in=290b"},
		"two copy-gets":       {"copy-get max 32768 in=29b", "copy-get max 32768 in=29b"},
		"another op after":    {"copy-get max 32768 in=29b", "stat"},
		"a longer max":        {"copy-get max 327680 in=29b"},
		"a doubled space":     {"copy-get max  32768 in=29b"},
	} {
		if copyFirstChunk(ops, multiChunkLimit, 0) || copyLaterChunk(append([]string{"assert-version v5"}, ops...), multiChunkLimit, 5, 0) {
			t.Error("copy-get with the wrong cursor accepted:", name)
		}
	}
	if !copyFirstChunk([]string{"copy-get max 32768 in=40b"}, multiChunkLimit, 11) || copyFirstChunk([]string{"copy-get max 32768 in=40b"}, multiChunkLimit, 12) {
		t.Fatal("an 11-byte OMAP position misjudged")
	}
	sent := objecterRequestsSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.3",
		Ops: []objecterRequestsOp{{TID: 9, PG: "3.5", OSD: 0, Attempts: 1, OSDOps: first, CopyGetMax: []uint64{32768}}}}
	if op, err := checkFirstChunkSent(sent, route, 0, false); err != nil || op.TID != 9 {
		t.Fatal("sent first chunk refused:", err)
	}
	pausedSent := sent
	pausedSent.Ops = slices.Clone(sent.Ops)
	pausedSent.Ops[0].Paused = true
	if _, err := checkFirstChunkSent(pausedSent, route, 0, true); err != nil {
		t.Fatal("first chunk paused after its send refused:", err)
	}
	if _, err := checkFirstChunkSent(pausedSent, route, 0, false); err == nil {
		t.Error("a paused first chunk accepted as running")
	}
	if _, err := checkFirstChunkSent(sent, route, 0, true); err == nil {
		t.Error("a running first chunk accepted as paused")
	}
	for name, edit := range map[string]func(*objecterRequestsSnapshot){
		"never sent":      func(r *objecterRequestsSnapshot) { r.Ops[0].Attempts = 0 },
		"sent twice":      func(r *objecterRequestsSnapshot) { r.Ops[0].Attempts = 2 },
		"later chunk":     func(r *objecterRequestsSnapshot) { r.Ops[0].OSDOps = later },
		"default chunk":   func(r *objecterRequestsSnapshot) { r.Ops[0].OSDOps = []string{"copy-get max 8388608 in=29b"} },
		"not initial":     func(r *objecterRequestsSnapshot) { r.Ops[0].OSDOps = []string{"copy-get max 32768 in=40b"} },
		"another OSD":     func(r *objecterRequestsSnapshot) { r.Ops[0].OSD = 2 },
		"no op":           func(r *objecterRequestsSnapshot) { r.Ops = nil },
		"two ops":         func(r *objecterRequestsSnapshot) { r.Ops = append(r.Ops, r.Ops[0]) },
		"incomplete":      func(r *objecterRequestsSnapshot) { r.Complete = false },
		"brackets differ": func(r *objecterRequestsSnapshot) { r.After.ID = 0 },
		"asked another":   func(r *objecterRequestsSnapshot) { r.OSD = 0 },
	} {
		r := sent
		r.Ops = slices.Clone(sent.Ops)
		edit(&r)
		if _, err := checkFirstChunkSent(r, route, 0, false); err == nil {
			t.Error("first chunk accepted:", name)
		}
	}

	client := opsInFlightSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.3", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.3", Epoch: 30, FlagPoint: "started", Events: []string{"queued_for_pg", "reached_pg", "started"}}}}
	held := objecterRequestsSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.3",
		Ops: []objecterRequestsOp{{TID: 10, PG: "3.5", OSD: 0, Paused: true, OSDOps: later, CopyGetMax: []uint64{32768}}}}
	if op, read, err := checkChunkHeld(client, held, route, gid, inc, multiChunkLimit, 5, 0, []uint64{9}); err != nil || op.TID != 5 || read.TID != 10 {
		t.Fatal("held second chunk refused:", err)
	}
	restarted := held
	restarted.Ops = []objecterRequestsOp{{TID: 11, PG: "3.5", OSD: 2, Paused: true, OSDOps: first, CopyGetMax: []uint64{32768}}}
	if _, _, err := checkChunkHeld(client, restarted, route, gid, inc, multiChunkLimit, 0, 0, []uint64{9, 10}); err != nil {
		t.Fatal("restarted first chunk refused:", err)
	}
	if _, _, err := checkChunkHeld(client, restarted, route, gid, inc, multiChunkLimit, 5, 0, []uint64{9, 10}); err == nil {
		t.Error("a first chunk accepted as the held later chunk")
	}
	if _, _, err := checkChunkHeld(client, held, route, gid, inc, multiChunkLimit, 0, 0, []uint64{9}); err == nil {
		t.Error("a later chunk accepted as a restarted first chunk")
	}
	// A fresh TID does not stand in for the cursor: a held copy-get whose
	// cursor is not the one the claim needs is refused either way.
	if _, _, err := checkChunkHeld(client, held, route, gid, inc, multiChunkLimit, 5, 11, []uint64{9}); err == nil {
		t.Error("a held copy-get without the expected OMAP position accepted")
	}
	omap := held
	omap.Ops = []objecterRequestsOp{{TID: 10, PG: "3.5", OSD: 0, Paused: true, OSDOps: []string{"assert-version v5", "copy-get max 32768 in=40b"}, CopyGetMax: []uint64{32768}}}
	if _, _, err := checkChunkHeld(client, omap, route, gid, inc, multiChunkLimit, 5, 0, []uint64{9}); err == nil {
		t.Error("a held copy-get with an OMAP position accepted as the data-only second chunk")
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot, *objecterRequestsSnapshot){
		"sent":          func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops[0].Attempts = 1 },
		"not paused":    func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops[0].Paused = false },
		"an earlier op": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops[0].TID = 9 },
		"another version": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) {
			r.Ops[0].OSDOps = []string{"assert-version v6", later[1]}
		},
		"no source op":    func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops = nil },
		"two source ops":  func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.Ops = append(r.Ops, r.Ops[0]) },
		"absence claimed": func(_ *opsInFlightSnapshot, r *objecterRequestsSnapshot) { r.AbsenceEstablished = true },
		"no client op":    func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops = nil },
		"another epoch":   func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].Epoch = 31 },
		"brackets differ": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.After.Epoch = 32 },
		"transaction issued": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = append(o.Ops[0].Events, "waiting for subops from 0,2")
		},
		"local commit": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = append(o.Ops[0].Events, "op_commit")
		},
		"answered": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = append(o.Ops[0].Events, "commit_sent")
		},
		"waiting subops": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].FlagPoint = "waiting for sub ops" },
		"reply sent": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].FlagPoint = "commit sent; apply or cleanup"
		},
	} {
		o, r := client, held
		o.Ops, r.Ops = slices.Clone(client.Ops), slices.Clone(held.Ops)
		o.Ops[0].Events = slices.Clone(client.Ops[0].Events)
		edit(&o, &r)
		if _, _, err := checkChunkHeld(o, r, route, gid, inc, multiChunkLimit, 5, 0, []uint64{9}); err == nil {
			t.Error("held chunk accepted:", name)
		}
	}

	lost := route
	lost.Epoch, lost.Up, lost.Acting = 33, []int32{1, 2}, []int32{1, 2}
	if err := checkReplicaLost(route, lost, 0); err != nil {
		t.Fatal("lost replica refused:", err)
	}
	for name, edit := range map[string]func(*osdFixtureOracle){
		"same epoch":      func(p *osdFixtureOracle) { p.Epoch = 30 },
		"primary moved":   func(p *osdFixtureOracle) { p.ID, p.PrimaryID = 2, 2 },
		"still up":        func(p *osdFixtureOracle) { p.Up = []int32{1, 0, 2} },
		"still acting":    func(p *osdFixtureOracle) { p.Acting = []int32{1, 2, 0} },
		"another PG":      func(p *osdFixtureOracle) { p.PGID = "4.4" },
		"restarted":       func(p *osdFixtureOracle) { p.Address = "v2:192.0.2.11:6800/2" },
		"not the primary": func(p *osdFixtureOracle) { p.PrimaryID = 2 },
	} {
		p := lost
		p.Up, p.Acting = slices.Clone(lost.Up), slices.Clone(lost.Acting)
		edit(&p)
		if checkReplicaLost(route, p, 0) == nil {
			t.Error("lost replica accepted:", name)
		}
	}
}
