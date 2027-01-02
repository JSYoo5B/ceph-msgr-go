package integration_test

import (
	"testing"
)

func TestErasureCopyPairs(t *testing.T) {
	for pair, want := range map[erasureCopyPair]struct {
		topology string
		max      int
	}{
		erasurePairK2M2ToK3M1: {topology: "4", max: 36864},
		erasurePairK3M1ToK2M2: {topology: "4", max: 32768},
		erasurePairK4M2ToK3M1: {topology: "6", max: 36864},
	} {
		// Both widths fit the topology that hosts the pair.
		if pair.topology != want.topology || pair.source.size() > 6 || pair.topology == "4" && (pair.source.size() > 4 || pair.dest.size() > 4) {
			t.Errorf("%s: topology %q", pair, pair.topology)
		}
		if got := erasureCopyGetMax(erasureFacts{chunk: 4096}, pair.dest); got != want.max {
			t.Errorf("%s: copy-get max %d, want %d", pair, got, want.max)
		}
	}
	if erasurePairK2M2ToK3M1.String() != "k=2,m=2 onto k=3,m=1" {
		t.Fatal(erasurePairK2M2ToK3M1.String())
	}
}

func TestHeldCommitSource(t *testing.T) {
	src := osdFixtureOracle{ID: 0, PrimaryID: 0, Acting: []int32{0, 1, 2, 3}}
	for _, c := range []struct {
		name            string
		route           osdFixtureOracle
		primary, frozen int32
		k               int
		accept          bool
	}{
		{name: "replicated source", route: osdFixtureOracle{ID: 0, PrimaryID: 0, Acting: []int32{0, 1, 2}}, primary: 1, frozen: 2, k: 0, accept: true},
		{name: "replicated source on the destination primary", route: osdFixtureOracle{ID: 1, PrimaryID: 1, Acting: []int32{1, 0, 2}}, primary: 1, frozen: 2, k: 0, accept: false},
		{name: "replicated source on the frozen OSD", route: osdFixtureOracle{ID: 2, PrimaryID: 2, Acting: []int32{2, 1, 0}}, primary: 1, frozen: 2, k: 0, accept: false},
		{name: "frozen parity shard of k=2", route: src, primary: 1, frozen: 3, k: 2, accept: true},
		{name: "frozen data shard of k=2", route: src, primary: 3, frozen: 1, k: 2, accept: false},
		{name: "frozen parity shard of k=3", route: src, primary: 1, frozen: 3, k: 3, accept: true},
		{name: "frozen data shard of k=3", route: src, primary: 1, frozen: 2, k: 3, accept: false},
		{name: "not the primary", route: osdFixtureOracle{ID: 0, PrimaryID: 1, Acting: []int32{0, 1, 2, 3}}, primary: 2, frozen: 3, k: 2, accept: false},
		{name: "acting set without parity", route: osdFixtureOracle{ID: 0, PrimaryID: 0, Acting: []int32{0, 1}}, primary: 2, frozen: 3, k: 2, accept: false},
	} {
		if got := heldCommitSource(c.route, c.primary, c.frozen, c.k); got != c.accept {
			t.Errorf("%s: accepted %t", c.name, got)
		}
	}
}
