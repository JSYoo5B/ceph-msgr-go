package integration_test

//ceph:job

import "testing"

// The snapshot cells of
// TestCephOSDErasureOptimizedCopyFromErasureToErasureSnapshotLossIntegration on
// the k=3,m=1 to k=2,m=2
// pair: a copy from a clone, unversioned and pinned to the clone's user
// version, loses the destination primary, a shared non-primary shard or the
// source primary between its two chunks, or the destination primary while
// its final transaction is held. A clone lives in its head's PG, so the
// held cells need the same source placement as a head copy: the frozen
// destination shard on the source's parity shard (heldCommitPlacement).
// Every second copy-get starts inside a stripe of the source and reads the
// clone's extent from its three data shards.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-frozen-tickets
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1ToK2M2CopyFromErasureToErasureSnapshotLossIntegration(t *testing.T) {
	runCopyErasurePairLoss(t, erasurePairK3M1ToK2M2, "osd-erasure-copyfrom-k3m1-to-k2m2-snapshot-loss-results.json", copyErasurePairSnapshotLossCells(), copyErasurePairLossHooks{})
}
