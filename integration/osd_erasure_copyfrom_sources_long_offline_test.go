package integration_test

import (
	"fmt"
	"slices"
	"testing"
)

func TestCopyFromErasureSourceJudgements(t *testing.T) {
	for _, c := range []struct {
		cell copyErasureSourceCell
		want string
	}{
		{cell: copyErasureSourceCell{copyPrimaryChangeCase: copyPrimaryChangeCases[0], changed: false, pinned: false}, want: "COPY_FROM/data"},
		{cell: copyErasureSourceCell{copyPrimaryChangeCase: copyPrimaryChangeCases[1], changed: false, pinned: true}, want: "COPY_FROM2/data-pinned"},
		{cell: copyErasureSourceCell{copyPrimaryChangeCase: copyPrimaryChangeCases[0], changed: true, pinned: false}, want: "COPY_FROM/head-change"},
		{cell: copyErasureSourceCell{copyPrimaryChangeCase: copyPrimaryChangeCases[1], changed: true, pinned: true}, want: "COPY_FROM2/head-change-pinned"},
	} {
		if got := c.cell.label(); got != c.want {
			t.Errorf("label %q, want %q", got, c.want)
		}
	}

	dst := osdFixtureOracle{Acting: []int32{1, 0, 2, 3}, ID: 1}
	for _, c := range []struct {
		src   osdFixtureOracle
		osd   int32
		shard int
	}{
		// osd.3 is outside the source PG, so it is preferred.
		{src: osdFixtureOracle{Acting: []int32{0, 2, 1}, ID: 0}, osd: 3, shard: 3},
		// Every candidate replicates the source: the first one.
		{src: osdFixtureOracle{Acting: []int32{2, 3, 0}, ID: 2}, osd: 0, shard: 1},
		{src: osdFixtureOracle{Acting: []int32{0, 3, 2}, ID: 0}, osd: 2, shard: 2},
	} {
		osdID, shard, err := copyErasureLostShard(dst, c.src)
		if err != nil || osdID != c.osd || shard != c.shard {
			t.Errorf("lost shard for source %v: osd.%d shard %d (%v); want osd.%d shard %d", c.src.Acting, osdID, shard, err, c.osd, c.shard)
		}
	}
	if _, _, err := copyErasureLostShard(osdFixtureOracle{Acting: []int32{1, 0}, ID: 1}, osdFixtureOracle{ID: 0}); err == nil {
		t.Error("a shard was picked where only the two primaries hold the PG")
	}
	if osdID, _, err := copyErasureLostShard(osdFixtureOracle{Acting: []int32{1, crushItemNone, 2}, ID: 1}, osdFixtureOracle{ID: 0}); err != nil || osdID != 2 {
		t.Error("an empty position was picked", osdID, err)
	}

	// The held final transaction: the source read is complete, the client op
	// is unanswered and the primary's own shard still lists the temporary
	// object.
	const gid = 4641
	route := osdFixtureOracle{Up: []int32{1, 0, 2, 3}, Acting: []int32{1, 0, 2, 3}, Replicas: 4, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: 0, PoolType: 3, Epoch: 30, PGID: "4.3", RawPGID: "4.d6c2a1e3", Address: "v2:192.0.2.11:6800/1"}
	temp := "#-6:c7a5d36b:::temp_4.3s0_0_4123_1:head#"
	ops := opsInFlightSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.3s0", Epoch: 30, FlagPoint: "started", Events: []string{"queued_for_pg", "reached_pg", "started"}}}}
	objecter := objecterRequestsSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3"}
	staging := copyStagingSnapshot{OSD: 1, PGID: "4.3", Shard: 0, Collection: "4.3s0_head", Max: 4096, Objects: 3, Complete: true, Temp: []string{"0" + temp}}
	if op, err := checkCommitHeld(ops, objecter, staging, route, gid, 5, temp); err != nil || op.TID != 5 {
		t.Fatal("held commit refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot, *objecterRequestsSnapshot, *copyStagingSnapshot){
		"source read pending": func(_ *opsInFlightSnapshot, o *objecterRequestsSnapshot, _ *copyStagingSnapshot) {
			o.Ops = []objecterRequestsOp{{TID: 9, PG: "3.5", OSD: 0, Attempts: 1}}
		},
		"temporary renamed": func(_ *opsInFlightSnapshot, _ *objecterRequestsSnapshot, s *copyStagingSnapshot) { s.Temp = nil },
		"another temporary": func(_ *opsInFlightSnapshot, _ *objecterRequestsSnapshot, s *copyStagingSnapshot) {
			s.Temp = []string{"0#-6:c7a5d36b:::temp_4.3s0_0_4123_2:head#"}
		},
		"copy answered": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot, _ *copyStagingSnapshot) { o.Ops = nil },
		"commit sent": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot, _ *copyStagingSnapshot) {
			o.Ops[0].Events = append(slices.Clone(o.Ops[0].Events), "commit_sent")
		},
		"another op": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot, _ *copyStagingSnapshot) {
			o.Ops[0].TID, o.Ops[0].Reqid = 6, "client.4641.33:6"
		},
		"absence claimed": func(_ *opsInFlightSnapshot, o *objecterRequestsSnapshot, _ *copyStagingSnapshot) {
			o.AbsenceEstablished = true
		},
		"incomplete listing": func(_ *opsInFlightSnapshot, _ *objecterRequestsSnapshot, s *copyStagingSnapshot) { s.Complete = false },
	} {
		o, b, st := ops, objecter, staging
		o.Ops = slices.Clone(ops.Ops)
		edit(&o, &b, &st)
		if _, err := checkCommitHeld(o, b, st, route, gid, 5, temp); err == nil {
			t.Error("held commit accepted:", name)
		}
	}

	// A k=3 destination rounds the lowered chunk up: every copy-get prints
	// that max, and one printing the configured 32 KiB is not the chunk.
	limit := copyErasureChunkLimit(multiChunkLimit, 3*4096)
	rounded := []string{"assert-version v5", fmt.Sprintf("copy-get max %d in=29b", limit)}
	if limit != 36864 || !copyLaterChunk(rounded, limit, 5, 0) || copyLaterChunk(rounded, multiChunkLimit, 5, 0) ||
		copyLaterChunk([]string{"assert-version v5", "copy-get max 32768 in=29b"}, limit, 5, 0) || !copyChunkShape(rounded[1:], limit, 0, 0) {
		t.Fatal("rounded copy-get max misjudged")
	}
	if erasureCopyGetMax(erasureFacts{chunk: 4096}, erasureK3M1) != 36864 || erasureCopyGetMax(erasureFacts{chunk: 4096}, erasureK2M2) != multiChunkLimit ||
		erasureCopyGetMax(erasureFacts{chunk: 16384}, erasureK4M2) != 65536 {
		t.Fatal("erasure copy-get max misjudged")
	}
}
