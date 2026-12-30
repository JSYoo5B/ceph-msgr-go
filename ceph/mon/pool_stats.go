package mon

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// PoolStat holds the unscaled counters of one pool_stat_t. Bytes and Objects
// repeat Sum.NumBytes and Sum.NumObjects. Raw is the complete caller-owned
// pool_stat_t, including its version and fields outside this projection.
//
// Store is the sum of the per-pool store reports in a version 7 record, and
// NumStoreStats is how many store reports were added to it. A zero count means
// that no store reported the pool, so a zero Store then says nothing about its
// allocation. With a positive count a zero is a reported zero. Store is nil
// for a version 4 record, which has no store statistics. The MON sends that
// version to a session without OSDENC.
type PoolStat struct {
	Bytes, Objects int64
	Sum            ceph.ObjectStatSum
	Store          *ceph.StoreStatfs
	NumStoreStats  int32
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
