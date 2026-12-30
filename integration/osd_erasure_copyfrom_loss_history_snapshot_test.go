package integration_test

//ceph:job

import (
	"testing"
)

// The same captures for a copy from a clone (the snapshot cells of
// TestCephOSDErasureOptimizedCopyFromErasureToErasureSnapshotLossIntegration)
// on the k=2,m=2 to k=3,m=1 pair: the destination primary is lost between
// two chunks or in the held final transaction, and one explicit
// resubmission with the same snap id copies the clone. The copy's entry
// names no source request (the clone's own source log entries carry an
// empty request ID for the cloning write, PrimaryLogPG.cc:8777-8782), so
// every log that holds the copy holds it once with none of the source
// requests (copyLossJudge).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-frozen-tickets,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedCopyFromSnapshotLossHistoryIntegration(t *testing.T) {
	runCopyErasureLossHistory(t, erasurePairK2M2ToK3M1, "osd-erasure-copyfrom-snapshot-loss-history-results.json", true)
}
