package integration_test

//ceph:job

import "testing"

// The snapshot cells on the k=4,m=2 to k=3,m=1 pair of the six-OSD
// topology. A lost source primary must also hold a destination shard, so
// the source is named until its primary is one of the destination PG's
// four OSDs; the held cells need the frozen destination shard on one of the
// source's two parity shards.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-frozen-tickets
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2ToK3M1CopyFromErasureToErasureSnapshotLossIntegration(t *testing.T) {
	runCopyErasurePairLoss(t, erasurePairK4M2ToK3M1, "osd-erasure-copyfrom-k4m2-to-k3m1-snapshot-loss-results.json", copyErasurePairSnapshotLossCells(), copyErasurePairLossHooks{})
}
