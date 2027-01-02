package integration_test

import (
	"slices"
	"testing"
)

func TestErasureCopySourceMoved(t *testing.T) {
	before := osdFixtureOracle{
		Pool: 3, PoolType: 3, Name: "source", PGID: "3.2", Replicas: 4, MinSize: 3, Epoch: 30,
		ID: 1, PrimaryID: 1, Shard: 0, Up: []int32{1, 0, 2, 3}, Acting: []int32{1, 0, 2, 3},
	}
	for _, tc := range []struct {
		name   string
		change func(*osdFixtureOracle, *copyIntervalQuery)
	}{
		{name: "accept-new-primary", change: nil},
		{name: "old-shard", change: func(p *osdFixtureOracle, _ *copyIntervalQuery) { p.Shard = 0 }},
		{name: "remapped-survivors", change: func(p *osdFixtureOracle, q *copyIntervalQuery) {
			p.Acting = []int32{crushItemNone, 0, 3, 2}
			q.Acting = p.Acting
		}},
		{name: "old-interval", change: func(_ *osdFixtureOracle, q *copyIntervalQuery) { q.SameIntervalSince = 30 }},
		{name: "wrong-query-shard", change: func(_ *osdFixtureOracle, q *copyIntervalQuery) { q.PGID = "3.2s0" }},
		{name: "not-active", change: func(_ *osdFixtureOracle, q *copyIntervalQuery) { q.State = "peering" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := before
			now.ID, now.PrimaryID, now.Shard, now.Epoch = 0, 0, 1, 33
			now.Acting = []int32{crushItemNone, 0, 2, 3}
			now.Up = slices.Clone(now.Acting)
			query := copyIntervalQuery{State: "active+undersized+degraded", Epoch: 33, Up: now.Up, Acting: now.Acting, PGID: "3.2s1", SameIntervalSince: 32}
			if tc.change != nil {
				tc.change(&now, &query)
			}
			code := 0
			got, err := checkErasureCopySourceMoved(before, copyIntervalObservation{Before: &now, After: &now, Code: &code, Query: &query})
			if tc.change != nil {
				if err == nil {
					t.Fatalf("invalid observation was accepted: %+v", got)
				}
			} else if err != nil || got.Primary != 0 || got.Shard != 1 || got.IntervalSince != 32 {
				t.Fatalf("new source observation: %+v, %v", got, err)
			}
		})
	}
}
