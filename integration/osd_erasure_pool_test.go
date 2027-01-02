package integration_test

import (
	"context"
	"slices"
	"testing"
	"time"
)

// erasureOwnedPool creates the owned erasure-coded pool of a restriction
// test in slot 1 and registers its checked removal.
func erasureOwnedPool(t *testing.T, ctx context.Context, width erasureWidth, optimized, overwrites bool) poolReceipt {
	t.Helper()
	return createErasurePool(t, ctx, erasurePoolSpec{width: width, optimized: optimized, overwrites: overwrites, plugin: "isa", pgs: 8, slot: 1}, t.Cleanup)
}

type erasurePoolSpec struct {
	width                 erasureWidth
	optimized, overwrites bool
	plugin                string
	pgs, slot             int
}

func createErasurePool(t *testing.T, ctx context.Context, spec erasurePoolSpec, register func(func())) poolReceipt {
	t.Helper()
	width, optimized, overwrites := spec.width, spec.optimized, spec.overwrites
	if spec.pgs == 0 {
		spec.pgs = 1
		if isReplicatedPGFixtureProfile() {
			spec.pgs = 8
		}
	}
	register(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		r := nativePool(t, cleanup, "cleanup", nil)
		if !r.PoolsRemoved {
			t.Error("owned erasure-coded pool was not removed")
		}
		if slices.Contains(r.ECProfilesRemaining, width.profile) {
			t.Error("owned erasure-code profile was not removed", width.profile)
		}
	})
	created := nativePool(t, ctx, "create", map[string]any{"slot": spec.slot, "pg_num": spec.pgs, "hashpspool": isReplicatedPGFixtureProfile(), "erasure": true, "width": width.name, "optimized": optimized, "plugin": spec.plugin, "overwrites": overwrites})
	if created.PoolType != 3 || created.Size != width.size() || created.ECOptimized != optimized || created.Width != width.name || created.ErasureCodeProfile != width.profile ||
		created.ECOverwrites == nil || *created.ECOverwrites != overwrites {
		t.Fatal("pool is not the requested erasure-coded shape", created.PoolType, created.Size, created.ECOptimized, created.Width, created.ErasureCodeProfile, created.ECOverwrites)
	}
	return created
}
