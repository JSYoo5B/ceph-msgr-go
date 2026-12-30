package integration_test

//ceph:job

import "testing"

// The loss cells on the k=4,m=2 to k=3,m=1 pair. The source's min_size is
// five of six shards and the destination's three of four. A lost source
// primary must also hold a destination shard, so the source is named until
// its primary is one of the destination PG's four OSDs. The held final
// transaction needs the frozen destination shard on one of the source's two
// parity shards; with the destination primary, the frozen OSD and the
// source primary excluded, a destination replica is left to lose in it.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-frozen-tickets
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2ToK3M1CopyFromErasureToErasureLossIntegration(t *testing.T) {
	runCopyErasurePairLoss(t, erasurePairK4M2ToK3M1, "osd-erasure-copyfrom-k4m2-to-k3m1-loss-results.json", copyErasurePairHeadLossCells(), copyErasurePairLossHooks{})
}
