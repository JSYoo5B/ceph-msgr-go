package integration_test

//ceph:job

import "testing"

// The shard captures of
// TestCephOSDErasureOptimizedCopyFromErasureToErasureLossHistoryIntegration on
// the k=3,m=1 to k=2,m=2
// pair: the destination primary of a head copy lost between two chunks and
// in the held final transaction, the degraded PG captured twice before
// recovery with the lost primary's own stopped store, and every shard
// captured after recovery.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-frozen-tickets,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1ToK2M2CopyFromErasureToErasureLossHistoryIntegration(t *testing.T) {
	runCopyErasureLossHistory(t, erasurePairK3M1ToK2M2, "osd-erasure-copyfrom-k3m1-to-k2m2-loss-history-results.json", false)
}

// The same captures for a copy from a clone on the k=3,m=1 to k=2,m=2 pair.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-frozen-tickets,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1ToK2M2CopyFromSnapshotLossHistoryIntegration(t *testing.T) {
	runCopyErasureLossHistory(t, erasurePairK3M1ToK2M2, "osd-erasure-copyfrom-k3m1-to-k2m2-snapshot-loss-history-results.json", true)
}
