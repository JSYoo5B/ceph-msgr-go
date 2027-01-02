package integration_test

import (
	"testing"
)

func TestCopyFromErasureChunkJudgements(t *testing.T) {
	for _, c := range []struct{ limit, stripe, want int }{{limit: 32768, stripe: 8192, want: 32768}, {limit: 32768, stripe: 16384, want: 32768}, {limit: 32768, stripe: 32768, want: 32768}, {limit: 32768, stripe: 12288, want: 36864}, {limit: 32768, stripe: 65536, want: 65536}, {limit: 32768, stripe: 0, want: 32768}} {
		if got := copyErasureChunkLimit(c.limit, c.stripe); got != c.want {
			t.Errorf("chunk %d at stripe %d: %d, want %d", c.limit, c.stripe, got, c.want)
		}
	}

	// The op tracker of an erasure-coded primary names the client op by the
	// primary's shard of the PG; a replicated PG's op names the PG.
	const gid, inc = 4641, 33
	route := osdFixtureOracle{Up: []int32{1, 0, 2, 3}, Acting: []int32{1, 0, 2, 3}, Replicas: 4, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: 0, PoolType: 3, Epoch: 30, PGID: "4.3", RawPGID: "4.d6c2a1e3", Address: "v2:192.0.2.11:6800/1"}
	ops := opsInFlightSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.3s0", Epoch: 30, FlagPoint: "started"}}}
	objecter := objecterRequestsSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3"}
	if op, err := checkCopyClientOp(ops, objecter, route, gid, inc); err != nil || op.TID != 5 {
		t.Fatal("EC client op refused:", err)
	}
	for name, pgid := range map[string]string{"no shard": "4.3", "raw PG": "4.d6c2a1e3", "another shard": "4.3s1", "another PG": "4.4s0"} {
		o := ops
		o.Ops = []opsInFlightOp{ops.Ops[0]}
		o.Ops[0].PGID = pgid
		if _, err := checkCopyClientOp(o, objecter, route, gid, inc); err == nil {
			t.Error("EC client op accepted:", name)
		}
	}
	replicated := route
	replicated.Shard, replicated.PoolType, replicated.Replicas = -1, 1, 3
	o := ops
	o.Before, o.After, o.Ops = replicated, replicated, []opsInFlightOp{ops.Ops[0]}
	r := objecter
	r.Before, r.After = replicated, replicated
	for name, c := range map[string]struct {
		pgid string
		ok   bool
	}{"the PG": {pgid: "4.3", ok: true}, "the raw PG": {pgid: "4.d6c2a1e3", ok: true}, "a shard": {pgid: "4.3s0", ok: false}} {
		o.Ops[0].PGID = c.pgid
		if _, err := checkCopyClientOp(o, r, replicated, gid, inc); (err == nil) != c.ok {
			t.Error("replicated client op misjudged:", name, err)
		}
	}
}
