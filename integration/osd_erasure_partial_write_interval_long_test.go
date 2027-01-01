package integration_test

import (
	"slices"
	"testing"
	"time"
)

// erasurePartialWriteNewIntervalScenario: after the partial overwrite of
// the first control, which leaves the nonprimary data shards out, the PG's
// interval is ended once by an owned, self-restoring `pg repeer` and the PG
// must settle clean on its original placement in a newer interval; no
// daemon stops and no data moves. Every acting shard's store is captured
// again: the shards that hold the overwrite's entry are unchanged, and each
// nonprimary data shard still does not hold it, but its own last_update,
// last_complete and log head are now at the overwrite, past its last entry,
// and its own info holds the partial-write range of every left-out shard.
// The object is read back natively and through the Go client on the new
// placement record. The first Go write of the new interval, again confined
// to shard 0's chunk, must be held by every shard and name every shard; each
// nonprimary data shard then holds the full write and this write, and not
// the overwrite between them. This states what
// each shard's own log holds at capture time; it claims nothing about
// eviction, loss or replay, and it changes no primary.
// What the shards held in the intermediate interval, while the PG was not
// active, is not captured.
func erasurePartialWriteNewIntervalScenario(t *testing.T, width erasureWidth) {
	run := startPartialWriteRun(t, width, 600*time.Second)
	started := run.showInterval().Observation.Query.SameIntervalSince
	state := run.partialOverwrite()
	var records []shardPartialWrite
	for _, left := range state.want.skipped() {
		records = append(records, shardPartialWrite{Shard: left, From: state.want.full, To: state.want.patch})
	}
	// The interval change applies the range only if the primary recorded it.
	run.waitPrimaryRecords(records, started)
	changed := run.changeInterval()
	if before := changed.OriginObservation.Query; before.SameIntervalSince != started || !slices.Equal(before.Info.PartialWrites, records) {
		t.Fatalf("before the command the interval had started at epoch %d (%d at the first observation) and the primary's info held %+v", before.SameIntervalSince, started, before.Info.PartialWrites)
	}
	interval := changed.Observation.Query.SameIntervalSince

	writes := []shardWrite{
		{label: "full write", version: state.want.full, named: run.everyShard()},
		{label: "partial overwrite", version: state.want.patch, named: state.want.written},
	}
	keys := []pgHistoryTarget{state.fullKey, state.patchKey}
	// Only the pool's nonprimary shards may show a head past their entries.
	primary, shards := run.capture(keys, state.misses, run.facts.nonprimary)
	// Peering merges the primary's records into every acting shard's info.
	exact := func(int) [][]shardPartialWrite { return [][]shardPartialWrite{records} }
	run.requireShardLogs("after the interval change", primary, shards, state.want.object, writes, true, exact)
	run.observe("interval change", state.patched)

	const (
		readIncarnation  = 12
		firstIncarnation = 13
	)
	if read := run.read("read in the new interval", readIncarnation); read.UserVersion != state.patched.UserVersion {
		t.Fatalf("the Go read in the new interval returned user version %d; the overwrite's is %d", read.UserVersion, state.patched.UserVersion)
	}
	// Without the interval change this overwrite would leave the nonprimary
	// data shard out again; the first write of an interval names every shard.
	first := []byte("first\x00\xffwrite")
	const offset = 64
	if planned, left := run.plan(offset, len(first)); !slices.Equal(left, run.facts.nonprimary) {
		t.Fatalf("the overwrite [%d,+%d) names shards %v and leaves out %v by its bytes; this control needs the nonprimary shards %v left out", offset, len(first), planned, left, run.facts.nonprimary)
	}
	reply := run.overwrite("first write of the new interval", firstIncarnation, 1700009103, offset, first)
	if reply.UserVersion <= state.patched.UserVersion || reply.ReplayVersion.Epoch < interval {
		t.Fatalf("the first write of the new interval has user version %d (overwrite %d) and replay version %s; the interval started at epoch %d",
			reply.UserVersion, state.patched.UserVersion, replayVersion(reply), interval)
	}
	key := run.key(firstIncarnation, reply)
	writes = append(writes, shardWrite{label: "first write of the new interval", version: replayVersion(reply), named: run.everyShard()})
	t.Logf("first write of the new interval %s [%d,+%d) at %s, user version %d", key, offset, len(first), writes[2].version, reply.UserVersion)

	primary, shards = run.capture(append(keys, key), state.misses, nil)
	run.requireShardLogs("after the first write of the new interval", primary, shards, state.want.object, writes, false, func(shard int) [][]shardPartialWrite {
		if slices.Contains(run.facts.nonprimary, shard) {
			// A nonprimary shard never updates the records it merged.
			return [][]shardPartialWrite{records}
		}
		var reset []shardPartialWrite
		for _, left := range state.want.skipped() {
			reset = append(reset, shardPartialWrite{Shard: left, From: writes[2].version, To: writes[2].version})
		}
		return [][]shardPartialWrite{records, reset}
	})
	if ended := run.showInterval().Observation.Query.SameIntervalSince; ended != interval {
		t.Fatalf("the PG's interval started at epoch %d after the owned change and at epoch %d after the last capture", interval, ended)
	}
	t.Logf("the PG stayed in the interval that started at epoch %d", interval)
}

// TestCephOSDErasureOptimizedK2M2PartialWriteNewIntervalShardHistoryIntegration is erasurePartialWriteNewIntervalScenario on optimized isa
// k=2,m=2 (four OSDs; nonprimary shard {1}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2PartialWriteNewIntervalShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteNewIntervalScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1PartialWriteNewIntervalShardHistoryIntegration is erasurePartialWriteNewIntervalScenario on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1PartialWriteNewIntervalShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteNewIntervalScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2PartialWriteNewIntervalShardHistoryIntegration is erasurePartialWriteNewIntervalScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2PartialWriteNewIntervalShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteNewIntervalScenario(t, erasureK4M2)
}
