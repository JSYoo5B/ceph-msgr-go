package integration_test

import (
	"slices"
	"testing"
	"time"
)

// erasurePartialWriteDegradedWriteScenario: after the partial overwrite of
// the first control, which leaves the nonprimary data shards out, the OSD of
// the last of them is taken out of the PG by the fixture's forced kill.
// While the PG is active without it, the Go client overwrites a few bytes
// inside that shard's chunk, exactly once; the write must be acknowledged,
// and it is read back natively and through the Go client. The primary's own
// info must then show the range of every left-out shard reset to that
// write. The OSD is started again and the PG must be active+clean on its
// original placement in a newer interval, which includes the recovery of the
// object to the returned shard. Every acting shard's store is then
// captured: the returned shard holds all three entries with its head at the
// degraded write. Its copy therefore now holds the entry of the overwrite it
// was left out of, which names other shards only; it received that entry
// from the primary's log at its return. Every other shard holds exactly the
// writes that named it: on k>2 a left-out shard that stayed holds the full
// and the degraded write and not the overwrite, because the outage's
// peering advanced it through its range. The object is
// read back natively and through the Go client. This states what each
// shard's own log holds at capture time; it does not read the returned
// shard's chunk and claims nothing about eviction, loss or replay.
// Not run: a second degraded write, a write during recovery, and backfill
// instead of log recovery.
func erasurePartialWriteDegradedWriteScenario(t *testing.T, width erasureWidth) {
	run := startPartialWriteRun(t, width, 900*time.Second)
	started := run.showInterval().Observation.Query.SameIntervalSince
	state := run.partialOverwrite()
	skipped, left, records := run.leftOut(state)
	run.waitPrimaryRecords(records, started)

	outage := run.leave(left, started)
	absent := outage.absent.Observation.Query.SameIntervalSince
	if got := outage.absent.Observation.Query.Info; !slices.Equal(got.PartialWrites, records) || got.LastUpdate != state.want.patch {
		t.Fatalf("without the member the primary's info is at %s with the records %+v; want %s and %+v", got.LastUpdate, got.PartialWrites, state.want.patch, records)
	}
	const (
		degradedIncarnation     = 13
		absentReadIncarnation   = 14
		returnedReadIncarnation = 15
	)
	degraded := []byte("degraded\x00\xffwrite")
	// A few bytes into the absent shard's chunk of the first stripe: the
	// bytes that change are the ones that shard stores.
	offset := uint64(left)*(run.stripe/uint64(run.width.k)) + 5
	if planned, _ := run.plan(offset, len(degraded)); !slices.Contains(planned, left) {
		t.Fatalf("the write [%d,+%d) names shards %v by its bytes; this control needs it inside shard %d's chunk", offset, len(degraded), planned, left)
	}
	reply := run.overwrite("degraded write", degradedIncarnation, 1700009104, offset, degraded)
	if reply.UserVersion <= state.patched.UserVersion || reply.ReplayVersion.Epoch < absent {
		t.Fatalf("the degraded write has user version %d (overwrite %d) and replay version %s; the interval started at epoch %d",
			reply.UserVersion, state.patched.UserVersion, replayVersion(reply), absent)
	}
	key := run.key(degradedIncarnation, reply)
	writes := []shardWrite{
		{label: "full write", version: state.want.full, named: run.everyShard()},
		{label: "partial overwrite", version: state.want.patch, named: state.want.written},
		// The first write of an interval names every shard, the absent one
		// included.
		{label: "degraded write", version: replayVersion(reply), named: run.everyShard()},
	}
	t.Logf("degraded write %s [%d,+%d) at %s, user version %d, without osd.%d (shard %d)", key, offset, len(degraded), writes[2].version, reply.UserVersion, outage.osd, left)
	run.readVersion("read without the member", absentReadIncarnation, reply)
	// The return's peering must find the range reset: it then cannot advance
	// the returning shard, which gets every entry after its last_update. The
	// write names every shard, so it resets the range of every left-out
	// shard, present or away.
	reset := rangeRecords(skipped, writes[2].version, writes[2].version)
	run.waitAbsentRecords(outage, reset)

	returned := run.comeBack(outage)
	interval := returned.Observation.Query.SameIntervalSince
	primary, shards := run.capture([]pgHistoryTarget{state.fullKey, state.patchKey, key}, state.misses, nil)
	run.recoveredShardLogs("after the recovery", primary, shards, state.want.object, writes, left, func(int) [][]shardPartialWrite { return [][]shardPartialWrite{reset} })
	run.observe("recovery", reply)
	run.readVersion("read after the recovery", returnedReadIncarnation, reply)
	if ended := run.showInterval().Observation.Query.SameIntervalSince; ended != interval {
		t.Fatalf("the PG's interval started at epoch %d when the member was back and at epoch %d after the last capture", interval, ended)
	}
	t.Logf("the PG stayed in the interval that started at epoch %d", interval)
}

// TestCephOSDErasureOptimizedK2M2PartialWriteDegradedWriteShardHistoryIntegration is erasurePartialWriteDegradedWriteScenario on optimized isa
// k=2,m=2 (four OSDs; nonprimary shard {1}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2PartialWriteDegradedWriteShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteDegradedWriteScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1PartialWriteDegradedWriteShardHistoryIntegration is erasurePartialWriteDegradedWriteScenario on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1PartialWriteDegradedWriteShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteDegradedWriteScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2PartialWriteDegradedWriteShardHistoryIntegration is erasurePartialWriteDegradedWriteScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2PartialWriteDegradedWriteShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteDegradedWriteScenario(t, erasureK4M2)
}
