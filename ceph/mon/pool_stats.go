package mon

// PoolStat holds the unscaled object_stat_sum_t byte and object counters.
// Raw is the complete caller-owned pool_stat_t, including its version and
// fields outside this projection.
type PoolStat struct {
	Bytes, Objects int64
	Raw            []byte
}

// PoolStatsResult reports the MON's committed version and whether the MON
// collected per-pool usage figures. Pools contains only returned names.
// Check membership to distinguish an unknown pool or unavailable statistics
// from zero usage. The caller owns the map and its contents.
type PoolStatsResult struct {
	Version uint64
	PerPool bool
	Pools   map[string]PoolStat
}
