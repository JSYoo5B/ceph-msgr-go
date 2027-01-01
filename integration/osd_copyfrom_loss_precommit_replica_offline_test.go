package integration_test

import (
	"encoding/json"
	"testing"
)

func TestCopyPrecommitReplicaLossJudgement(t *testing.T) {
	type observation struct {
		original, current osdFixtureOracle
		ops               opsInFlightSnapshot
		objecter          objecterRequestsSnapshot
		interval          copyIntervalObservation
		prior             copyIntervalQuery
	}
	sample := func() observation {
		original := osdFixtureOracle{Up: []int32{2, 0, 1}, Acting: []int32{2, 0, 1}, Replicas: 3, MinSize: 2, Pool: 4, Name: "destination", ID: 2, PrimaryID: 2, Shard: -1, Epoch: 23, PGID: "4.1", RawPGID: "4.abc"}
		current := original
		current.Up, current.Acting, current.Epoch = []int32{2, 0}, []int32{2, 0}, 26
		ops := opsInFlightSnapshot{Complete: true, Before: current, After: current, OSD: 2, PGID: "4.1", Client: "client.4758.33", Ops: []opsInFlightOp{{Reqid: "client.4758.33:2", TID: 2, PGID: "4.1", Epoch: 23, FlagPoint: "waiting for sub ops", Events: []string{"waiting for subops from 0,1", "sub_op_commit_rec", "sub_op_commit_rec"}}}}
		objecter := objecterRequestsSnapshot{Complete: true, Before: current, After: current, OSD: 2, PGID: "4.1"}
		q := copyIntervalQuery{State: "active+clean", Epoch: 24, Up: []int32{2, 0, 1}, Acting: []int32{2, 0, 1}, PGID: "4.1", SameIntervalSince: 21}
		code := 0
		before, after := current, current
		return observation{original: original, current: current, ops: ops, objecter: objecter, interval: copyIntervalObservation{Before: &before, After: &after, Code: &code, Query: &q}, prior: q}
	}
	judge := func(o observation) error {
		_, err := checkReplicaLossStall(o.ops, o.objecter, o.interval, o.original, o.current, o.prior, 1, 4758, 2)
		return err
	}
	if err := judge(sample()); err != nil {
		t.Fatal("valid lagging PG refused:", err)
	}
	for name, change := range map[string]func(*observation){
		"replica still in placement":   func(o *observation) { o.current = o.original },
		"primary changed":              func(o *observation) { o.current.ID = 0 },
		"wrong survivors":              func(o *observation) { o.current.Acting = []int32{2, 1} },
		"placement epoch not advanced": func(o *observation) { o.current.Epoch = 23 },
		"unbracketed tracker":          func(o *observation) { o.ops.After.Epoch++ },
		"stale objecter":               func(o *observation) { o.objecter.Before.Epoch = 25; o.objecter.After.Epoch = 25 },
		"source read pending":          func(o *observation) { o.objecter.Ops = []objecterRequestsOp{{TID: 4}} },
		"different copy":               func(o *observation) { o.ops.Ops[0].TID = 3; o.ops.Ops[0].Reqid = "client.4758.33:3" },
		"new request epoch":            func(o *observation) { o.ops.Ops[0].Epoch = 26 },
		"local commit":                 func(o *observation) { o.ops.Ops[0].Events = append(o.ops.Ops[0].Events, "op_commit") },
		"one replica commit":           func(o *observation) { o.ops.Ops[0].Events = o.ops.Ops[0].Events[:2] },
		"PG consumed new map":          func(o *observation) { o.interval.Query.Epoch = 26 },
		"PG changed interval":          func(o *observation) { o.interval.Query.SameIntervalSince = 26 },
		"PG changed acting":            func(o *observation) { o.interval.Query.Acting = []int32{2, 0} },
		"missing query":                func(o *observation) { o.interval.Query = nil },
		"unbracketed query":            func(o *observation) { o.interval.After.Epoch++ },
		"query failed":                 func(o *observation) { *o.interval.Code = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			o := sample()
			change(&o)
			if err := judge(o); err == nil {
				t.Fatal("invalid post-loss observation accepted")
			}
		})
	}
}

func TestCopyPrecommitReplicaReceipt(t *testing.T) {
	var published []copyPrecommitReplicaReceipt
	t.Run("unknown without a wire reply", func(t *testing.T) {
		receipt := copyPrecommitReceipt{copyChunkLossReceipt: copyChunkLossReceipt{Unknown: &copyChunkUnknown{TID: 2, GlobalID: 4758, Incarnation: 33, Epoch: 23, Cause: "other"}}, Replica: &copyPrecommitReplicaLoss{OSD: 1}}
		publishAfterCleanups(t, func() { published = append(published, copyPrecommitReplicaReceipt{copyPrecommitReceipt: receipt}) })
		t.Cleanup(func() { receipt.ChunkRestore = true; receipt.Stalled.Verified = true })
	})
	raw, err := json.Marshal(published)
	if err != nil {
		t.Fatal(err)
	}
	var records []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &records); err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || string(records[0]["reply"]) != "null" || string(records[0]["chunk_restored"]) != "true" || len(records[0]["unknown_outcome"]) == 0 || !published[0].Stalled.Verified {
		t.Fatalf("unknown outcome/cleanup receipt lost or fabricated a wire reply: %s", raw)
	}
}
