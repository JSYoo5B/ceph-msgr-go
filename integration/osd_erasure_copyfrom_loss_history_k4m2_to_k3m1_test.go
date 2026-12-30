package integration_test

//ceph:job

import "testing"

// The shard captures of a head copy on the k=4,m=2 to k=3,m=1 pair of the
// six-OSD topology. The destination PG spans four of the six OSDs; only
// those are captured, and the lost primary's store is read at its empty
// position.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-frozen-tickets,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2ToK3M1CopyFromErasureToErasureLossHistoryIntegration(t *testing.T) {
	runCopyErasureLossHistory(t, erasurePairK4M2ToK3M1, "osd-erasure-copyfrom-k4m2-to-k3m1-loss-history-results.json", false)
}

// The same captures for a copy from a clone on the k=4,m=2 to k=3,m=1 pair.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-frozen-tickets,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2ToK3M1CopyFromSnapshotLossHistoryIntegration(t *testing.T) {
	runCopyErasureLossHistory(t, erasurePairK4M2ToK3M1, "osd-erasure-copyfrom-k4m2-to-k3m1-snapshot-loss-history-results.json", true)
}
