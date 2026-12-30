package integration_test

//ceph:job

import (
	"testing"
)

// TestCephOSDErasureOptimizedK4M2ShardBytesRecoveryIntegration is erasureShardBytesRecoveryScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2ShardBytesRecoveryIntegration(t *testing.T) {
	erasureShardBytesRecoveryScenario(t, erasureK4M2)
}
