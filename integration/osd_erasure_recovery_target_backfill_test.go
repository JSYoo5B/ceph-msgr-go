package integration_test

//ceph:job

import (
	"testing"
)

// TestCephOSDErasureOptimizedK2M2BackfillWriteIntegration is erasureRecoveryTargetWriteScenario with a backfill target on optimized isa
// k=2,m=2 (four OSDs; nonprimary shard {1}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2BackfillWriteIntegration(t *testing.T) {
	erasureRecoveryTargetWriteScenario(t, erasureK2M2, backfillTarget)
}

// TestCephOSDErasureOptimizedK3M1BackfillWriteIntegration is erasureRecoveryTargetWriteScenario with a backfill target on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1BackfillWriteIntegration(t *testing.T) {
	erasureRecoveryTargetWriteScenario(t, erasureK3M1, backfillTarget)
}

// TestCephOSDErasureOptimizedK4M2BackfillWriteIntegration is erasureRecoveryTargetWriteScenario with a backfill target on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2BackfillWriteIntegration(t *testing.T) {
	erasureRecoveryTargetWriteScenario(t, erasureK4M2, backfillTarget)
}
