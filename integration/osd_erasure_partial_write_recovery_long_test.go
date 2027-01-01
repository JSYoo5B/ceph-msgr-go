package integration_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// What a nonprimary data shard of an optimized erasure-coded PG holds after
// its OSD left the PG and returned, following a partial write that left the
// shard out. The pinned source (Ceph v20.2.4) makes two cases deterministic:
//
//   - Nothing was written while the OSD was away. The primary still holds the
//     partial-write range of the shard, applies it to the returning shard's
//     info, finds it up to date and activates it with its info alone
//     (src/osd/PeeringState.cc:324-364, :422-428, :3026-3051). As after any
//     interval change, the shard's head is then past its last entry and it
//     has not received the entry.
//   - One write was acknowledged while the OSD was away. It is the first
//     write of its interval and names every shard
//     (src/osd/ECCommon.cc:998-1010, src/osd/ECTransaction.cc:597-603). Its
//     roll-forward on a shard that can be primary resets the absent shard's
//     range to the empty range at that write (src/osd/PGBackend.cc:475-490),
//     which starts after the returning shard's last_update and so cannot
//     advance it (src/osd/PeeringState.cc:324-364). The primary then sends
//     every log entry after the shard's last_update
//     (src/osd/PeeringState.cc:3103-3112), the shard appends all of them
//     (src/osd/PGLog.cc:455-514, src/osd/PGLog.h:1422-1436) and only the
//     entries that name it make its object missing
//     (src/osd/osd_types.h:5161-5203). The returned shard
//     therefore holds the entry of the overwrite it was left out of, received
//     from the primary's log, and the object is recovered to it.
//
// The OSD leaves through the fixture's forced kill of an owned OSD and
// returns through its start, as in the existing degraded-write tests. These
// consumer helpers are test-only and nothing is exported.

// checkPGAbsent rechecks one observation of the PG without the member of one
// acting position, independently of the oracle's judgement
// (tools/osd_pg_interval_oracle.py absent_failures): two identical placement
// records around a query that the unchanged primary answered for its own
// shard as active and undersized, on up and acting sets that equal the
// recorded ones except for that one empty position, without a pg_temp, at a
// newer epoch, in an interval that started after since and in which the PG
// has started.
func checkPGAbsent(r pgIntervalReceipt, origin osdFixtureOracle, shard int, since uint32) error {
	if r.Action != "absent" || !r.Settled || len(r.Failures) != 0 || r.CommandSent || r.Command != nil {
		return fmt.Errorf("not an accepted observation without a command: action %q, %q", r.Action, r.Failures)
	}
	if shard < 0 || shard >= len(origin.Acting) || shard == int(origin.Shard) || slices.Contains(origin.Acting, crushItemNone) || since == 0 || since > origin.Epoch {
		return fmt.Errorf("position %d of %v, with an interval since epoch %d, is not an absent member of a complete acting set", shard, origin.Acting, since)
	}
	o := r.Observation
	if o.Before == nil || o.After == nil || !reflect.DeepEqual(o.Before, o.After) {
		return fmt.Errorf("the placement records around the query differ or are missing: %s", o.PlacementFailure)
	}
	holed := slices.Clone(origin.Acting)
	holed[shard] = crushItemNone
	want := origin
	want.Up, want.Acting, want.Epoch = holed, holed, o.Before.Epoch
	if !reflect.DeepEqual(*o.Before, want) || o.Before.Epoch <= origin.Epoch || o.Before.PGTemp {
		return fmt.Errorf("the placement %+v is not the recorded one at a newer epoch with position %d alone empty: %+v", *o.Before, shard, origin)
	}
	q := o.Query
	if q == nil || o.Code != 0 || o.QueryFailure != "" {
		return fmt.Errorf("no complete pg query reply: code %d, %s", o.Code, o.QueryFailure)
	}
	states := strings.Split(q.State, "+")
	slices.Sort(states)
	if !slices.Equal(states, []string{"active", "undersized"}) && !slices.Equal(states, []string{"active", "degraded", "undersized"}) {
		return fmt.Errorf("the primary reports %q, not an active undersized PG", q.State)
	}
	if !slices.Equal(q.Up, holed) || !slices.Equal(q.Acting, holed) {
		return fmt.Errorf("the primary reports up %v and acting %v; want %v", q.Up, q.Acting, holed)
	}
	if q.Info.PGID != origin.PGID+"s"+strconv.Itoa(int(origin.Shard)) || q.Info.Shard != int(origin.Shard) {
		return fmt.Errorf("the query was answered for %s shard %d, not for shard %d of %s", q.Info.PGID, q.Info.Shard, origin.Shard, origin.PGID)
	}
	if q.SameIntervalSince <= since || q.SameIntervalSince > o.Before.Epoch || q.LastEpochStarted < q.SameIntervalSince {
		return fmt.Errorf("the interval started at epoch %d and the PG at epoch %d; the recorded interval started at %d and the placement is at epoch %d",
			q.SameIntervalSince, q.LastEpochStarted, since, o.Before.Epoch)
	}
	if q.Epoch < o.Before.Epoch {
		return fmt.Errorf("the primary is at map epoch %d, behind the placement's epoch %d", q.Epoch, o.Before.Epoch)
	}
	return nil
}

// checkPGReturned requires the clean observation after the OSD's return to
// be in an interval that started after the one in which the PG was active
// without it.
func checkPGReturned(r pgIntervalReceipt, origin osdFixtureOracle, absent uint32) error {
	if err := checkPGIntervalShown(r, origin); err != nil {
		return err
	}
	if q, epoch := r.Observation.Query, r.Observation.Before.Epoch; absent == 0 || q.SameIntervalSince <= absent || q.SameIntervalSince > epoch {
		return fmt.Errorf("the interval started at epoch %d; the PG was active without the member in the interval since epoch %d and the placement is at epoch %d", q.SameIntervalSince, absent, epoch)
	}
	return nil
}

// Bounds of the observations around an outage. The MON marks a killed OSD
// down once its peers report it, at the latest after their heartbeat grace,
// and a returning OSD boots, peers and recovers before the PG is clean.
const (
	shardOutageObservations = 150
	shardOutagePause        = time.Second
)

// shardOutage is one owned outage of the OSD that holds one acting shard.
type shardOutage struct {
	origin osdFixtureOracle
	shard  int
	osd    int32
	// since is the epoch at which the interval of origin started, absent the
	// accepted observation of the PG without the member.
	since  uint32
	absent pgIntervalReceipt
	// started says that the fixture started the OSD again.
	started bool
}

// adopt switches the run to a new placement record and a session to its
// primary.
func (r *partialWriteRun) adopt(fresh osdFixtureOracle) {
	r.t.Helper()
	_ = r.connection.Close()
	r.route = fresh
	r.connection = mutationConnection(r.t, r.client, r.ctx, fresh)
}

// observeAbsent takes one observation of the PG without the outage's member.
func (r *partialWriteRun) observeAbsent(ctx context.Context, o *shardOutage) (pgIntervalReceipt, error) {
	seen := nativePool(r.t, ctx, "pginterval", map[string]any{"action": "absent", "slot": partialWriteSlot, "object": partialWriteObject,
		"origin": o.origin, "shard": o.shard, "since": o.since}).PGInterval
	return seen, checkPGAbsent(seen, o.origin, o.shard, o.since)
}

// leave takes the OSD of one nonprimary acting shard out of the PG with the
// fixture's forced kill of an owned OSD and waits, within a bounded number
// of observations, until the PG is active on its original primary with that
// one position empty. It then adopts the placement record of that state. The
// cleanup it registers starts the OSD again if the test did not, and proves
// that the PG is active+clean on its original up and acting sets and primary
// without a pg_temp before the pool is removed; an up set that names the OSD
// again means that the map has it up and in.
func (r *partialWriteRun) leave(shard int, since uint32) *shardOutage {
	r.t.Helper()
	o := &shardOutage{origin: r.route, shard: shard, since: since}
	if !slices.Contains(r.facts.nonprimary, shard) || shard >= len(o.origin.Acting) || shard == int(o.origin.Shard) {
		r.t.Fatalf("shard %d is not a nonprimary shard of acting %v led by shard %d", shard, o.origin.Acting, o.origin.Shard)
	}
	o.osd = o.origin.Acting[shard]
	dir, name := os.Getenv("CEPH_MSGR_CONTROL_DIR"), strconv.FormatInt(int64(o.osd), 10)
	r.t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 240*time.Second)
		defer stop()
		if !o.started {
			if err := testcluster.ControlDaemon(cleanup, dir, "start", "osd", name); err != nil {
				r.t.Error("restart the killed OSD:", err)
				return
			}
		}
		var err error
		for attempt := 0; attempt < shardOutageObservations && cleanup.Err() == nil; attempt++ {
			shown := nativePool(r.t, cleanup, "pginterval", map[string]any{"action": "show", "slot": partialWriteSlot, "object": partialWriteObject, "origin": o.origin}).PGInterval
			if err = checkPGIntervalShown(shown, o.origin); err == nil {
				r.t.Logf("restored: pg %s is active+clean at epoch %d on up %v acting %v primary osd.%d without a pg_temp; osd.%d is up and in",
					o.origin.PGID, shown.Observation.Before.Epoch, shown.Observation.Before.Up, shown.Observation.Before.Acting, shown.Observation.Before.PrimaryID, o.osd)
				return
			}
			time.Sleep(shardOutagePause)
		}
		r.t.Error("the PG did not return to its original placement:", err)
	})
	killOwnedOSD(r.t, r.ctx, dir, name)
	var err error
	states := []string{}
	for attempt := 1; attempt <= shardOutageObservations; attempt++ {
		var seen pgIntervalReceipt
		if seen, err = r.observeAbsent(r.ctx, o); err == nil {
			o.absent = seen
			q := seen.Observation.Query
			r.t.Logf("pg %s without osd.%d (shard %d): epoch %d -> %d, interval since %d -> %d, up %v acting %v primary osd.%d shard %d, state %s; observation %d, states before it %v",
				o.origin.PGID, o.osd, shard, o.origin.Epoch, seen.Observation.Before.Epoch, since, q.SameIntervalSince, q.Up, q.Acting,
				seen.Observation.Before.PrimaryID, seen.Observation.Before.Shard, q.State, attempt, states)
			break
		}
		if q := seen.Observation.Query; q != nil && (len(states) == 0 || states[len(states)-1] != q.State) {
			states = append(states, q.State)
		}
		time.Sleep(shardOutagePause)
	}
	if err != nil {
		r.t.Fatalf("the PG did not become active without osd.%d: %v", o.osd, err)
	}
	r.logLivePrimary("without the member", o.absent)
	fresh := poolPlace(r.t, r.ctx, partialWriteSlot, partialWriteObject, "")
	if !samePlacement(fresh, *o.absent.Observation.After) || fresh.Epoch < o.absent.Observation.After.Epoch {
		r.t.Fatalf("placement moved after the PG became active without osd.%d: %+v vs %+v", o.osd, fresh, *o.absent.Observation.After)
	}
	r.adopt(fresh)
	return o
}

func (r *partialWriteRun) logLivePrimary(label string, seen pgIntervalReceipt) {
	q := seen.Observation.Query
	for _, peer := range append([]pgIntervalInfo{q.Info}, q.Peers...) {
		r.t.Logf("live primary %s: %s %s last_update %s last_complete %s log_tail %s, partial-write records %+v at epoch %d",
			label, peer.PGID, peer.Peer, peer.LastUpdate, peer.LastComplete, peer.LogTail, peer.PartialWrites, peer.PartialWritesEpoch)
	}
}

// intervalReobservations bounds the later observations of a PG state after
// its first accepted observation. The MON may publish an epoch that leaves
// the PG's sets unchanged (another OSD's up_thru, for example) before the
// primary has it; the primary then answers from its older map and that sample
// shows nothing about the PG's interval at the placement's epoch.
const intervalReobservations = 30

// intervalHeld classifies one later observation of a PG state against the
// accepted observation of that state, given the state's own check verdict err
// on it. It is held when err is nil and the primary reports the accepted
// interval. A primary that reports another interval has left it: a primary's
// map epoch does not go back, and the accepted observation's primary was not
// behind its placement, so a later interval start is a confirmed change even
// from a primary behind the current placement. Without that, a sample shows
// nothing and is inconclusive when a placement record or the query reply is
// missing, the placement changed around the query, or the primary is behind
// the placement's epoch. Every other refusal is a confirmed departure. The
// second result is nil exactly when the sample is held or inconclusive.
func intervalHeld(r pgIntervalReceipt, err error, accepted pgIntervalReceipt) (bool, error) {
	o, interval := r.Observation, accepted.Observation.Query.SameIntervalSince
	if q := o.Query; q != nil && q.SameIntervalSince != interval {
		return false, fmt.Errorf("the primary reports the interval since epoch %d, not the accepted one since epoch %d (%v)", q.SameIntervalSince, interval, err)
	}
	if err == nil {
		return true, nil
	}
	if o.Before == nil || o.After == nil || !reflect.DeepEqual(o.Before, o.After) || o.Query == nil || o.Query.Epoch < o.Before.Epoch {
		return false, nil
	}
	return false, err
}

// reobserveInterval observes a PG state again, within attempts observations
// spaced by pause, until one is held in the accepted interval (intervalHeld)
// and satisfies want. It fails at the first confirmed departure, and when no
// held observation satisfies want within the bound; an inconclusive sample
// never stands in for a held one. observe returns one sample and the state's
// own check verdict on it, unchanged.
func reobserveInterval(accepted pgIntervalReceipt, attempts int, pause time.Duration, observe func() (pgIntervalReceipt, error), want func(pgIntervalReceipt) bool) (pgIntervalReceipt, int, error) {
	last := "no observation"
	for attempt := 1; attempt <= attempts; attempt++ {
		seen, err := observe()
		held, left := intervalHeld(seen, err, accepted)
		if left != nil {
			return seen, attempt, fmt.Errorf("observation %d: %w", attempt, left)
		}
		if held && want(seen) {
			return seen, attempt, nil
		}
		if last = "held, without the wanted state"; !held {
			last = fmt.Sprintf("inconclusive: %v", err)
		}
		if attempt < attempts {
			time.Sleep(pause)
		}
	}
	return pgIntervalReceipt{}, attempts, fmt.Errorf("no held observation in the interval since epoch %d with the wanted state within %d observations; the last was %s",
		accepted.Observation.Query.SameIntervalSince, attempts, last)
}

// anyHeld wants every held observation.
func anyHeld(pgIntervalReceipt) bool { return true }

// waitAbsentRecords observes the live primary of the PG without the member
// until its own info holds exactly the partial-write records, within a
// bounded number of observations, in the interval in which the PG was
// accepted without the member. No client reply waits for the roll-forward
// that writes them, and the peering at the member's return reads them.
func (r *partialWriteRun) waitAbsentRecords(o *shardOutage, records []shardPartialWrite) {
	r.t.Helper()
	var got []shardPartialWrite
	seen, attempt, err := reobserveInterval(o.absent, intervalReobservations, time.Second,
		func() (pgIntervalReceipt, error) { return r.observeAbsent(r.ctx, o) },
		func(seen pgIntervalReceipt) bool {
			got = seen.Observation.Query.Info.PartialWrites
			return slices.Equal(got, records)
		})
	if err != nil {
		r.t.Fatalf("the live primary of the PG without osd.%d does not hold the partial-write records %+v (last held: %+v): %v", o.osd, records, got, err)
	}
	r.t.Logf("the live primary's info holds the partial-write records %+v at epoch %d (observation %d)", got, seen.Observation.Query.Info.PartialWritesEpoch, attempt)
}

// comeBack starts the outage's OSD again and waits, within a bounded number
// of observations, until the PG is active+clean on its original placement in
// an interval newer than the one in which it was active without the member.
// It then adopts the placement record of that state.
func (r *partialWriteRun) comeBack(o *shardOutage) pgIntervalReceipt {
	r.t.Helper()
	// The PG must still be active without the member, in the interval that
	// was observed, right before the OSD starts: one fresh accepted
	// observation in that interval, past samples the primary answered from
	// an older map.
	last, attempt, err := reobserveInterval(o.absent, intervalReobservations, shardOutagePause,
		func() (pgIntervalReceipt, error) { return r.observeAbsent(r.ctx, o) }, anyHeld)
	if err != nil {
		r.t.Fatalf("the PG is not shown active without osd.%d in its interval before the OSD was started: %v", o.osd, err)
	}
	absent := last.Observation.Query.SameIntervalSince
	r.t.Logf("pg %s still active without osd.%d at epoch %d in the interval since %d (observation %d)", o.origin.PGID, o.osd, last.Observation.Before.Epoch, absent, attempt)
	if err := testcluster.ControlDaemon(r.ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "start", "osd", strconv.FormatInt(int64(o.osd), 10)); err != nil {
		r.t.Fatal("start", o.osd, err)
	}
	o.started = true
	states := []string{}
	for attempt := 1; attempt <= shardOutageObservations; attempt++ {
		shown := nativePool(r.t, r.ctx, "pginterval", map[string]any{"action": "show", "slot": partialWriteSlot, "object": partialWriteObject, "origin": o.origin}).PGInterval
		if err = checkPGReturned(shown, o.origin, absent); err == nil {
			q := shown.Observation.Query
			r.t.Logf("pg %s with osd.%d back (shard %d): epoch %d, interval since %d (without it: %d), up %v acting %v primary osd.%d shard %d, state %s; observation %d, states before it %v",
				o.origin.PGID, o.osd, o.shard, shown.Observation.Before.Epoch, q.SameIntervalSince, absent, q.Up, q.Acting,
				shown.Observation.Before.PrimaryID, shown.Observation.Before.Shard, q.State, attempt, states)
			r.logLivePrimary("after the return", shown)
			// The returned OSD leads other PGs, and each primary of a new
			// interval has the MON record its up_thru before it activates
			// (src/osd/PeeringState.cc:1482-1493, :8094-8099), which is one
			// more map epoch. The fixture's readiness control waits until
			// every OSD is up and in and every PG reports active+clean; the
			// capture needs a map that no longer moves.
			if err := testcluster.ControlDaemon(r.ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "verify", "osd-ready", "clean"); err != nil {
				r.t.Fatal("the fixture did not return to every OSD up and every PG clean:", err)
			}
			// One held observation in the interval in which the PG was clean
			// again, past samples the primary answered from an older map.
			again, seen, err := reobserveInterval(shown, intervalReobservations, shardOutagePause, func() (pgIntervalReceipt, error) {
				s := nativePool(r.t, r.ctx, "pginterval", map[string]any{"action": "show", "slot": partialWriteSlot, "object": partialWriteObject, "origin": o.origin}).PGInterval
				return s, checkPGReturned(s, o.origin, absent)
			}, anyHeld)
			if err != nil {
				r.t.Fatalf("the PG left the interval since epoch %d in which it was clean again: %v", q.SameIntervalSince, err)
			}
			r.t.Logf("pg %s still clean at epoch %d in the interval since %d after the readiness control (observation %d)", o.origin.PGID, again.Observation.Before.Epoch, q.SameIntervalSince, seen)
			fresh := poolPlace(r.t, r.ctx, partialWriteSlot, partialWriteObject, "")
			if !samePlacement(fresh, *again.Observation.After) || fresh.Epoch < again.Observation.After.Epoch {
				r.t.Fatalf("placement moved after the PG was clean again: %+v vs %+v", fresh, *again.Observation.After)
			}
			r.facts.checkPlacement(r.t, fresh)
			r.adopt(fresh)
			return again
		}
		if q := shown.Observation.Query; q != nil && (len(states) == 0 || states[len(states)-1] != q.State) {
			states = append(states, q.State)
		}
		time.Sleep(shardOutagePause)
	}
	r.t.Fatalf("the PG did not return clean to its original placement with osd.%d: %v (states %v)", o.osd, err, states)
	return pgIntervalReceipt{}
}

// leftOut returns the shards the partial overwrite left out, which must be
// exactly the pool's nonprimary shards, and the partial-write record of each
// from the full write to the overwrite. The last of them is the one an
// outage control takes away; on a pool with more than one, the others stay.
func (r *partialWriteRun) leftOut(state partialOverwrite) (skipped []int, away int, records []shardPartialWrite) {
	r.t.Helper()
	skipped = state.want.skipped()
	if len(skipped) == 0 || !slices.Equal(skipped, r.facts.nonprimary) {
		r.t.Fatalf("the overwrite left out shards %v; this control needs exactly the nonprimary shards %v", skipped, r.facts.nonprimary)
	}
	return skipped, skipped[len(skipped)-1], rangeRecords(skipped, state.want.full, state.want.patch)
}

// rangeRecords is one partial-write record per shard, from one version to
// another, in shard order.
func rangeRecords(shards []int, from, to string) []shardPartialWrite {
	records := make([]shardPartialWrite, 0, len(shards))
	for _, shard := range shards {
		records = append(records, shardPartialWrite{Shard: shard, From: from, To: to})
	}
	return records
}

// erasurePartialWriteShardReturnScenario: after the partial overwrite of
// the first control, which leaves the nonprimary data shards out, the OSD of
// the last of them is taken out of the PG by the fixture's forced kill and
// the PG must become active on its original primary with that position
// empty. The object is read back natively and through the Go client, which
// the primary must answer without that shard. Nothing is written. The OSD is
// started again and the PG must be active+clean on its original placement in
// a newer interval. Every acting shard's store is then captured: the
// returned shard, and on k>2 every left-out shard that stayed, still holds
// only the full write's entry, with its head, last_update and last_complete
// at the overwrite, past its last entry, and the partial-write range of
// every left-out shard in its own info. This states what each shard's own log holds at capture
// time; it claims nothing about eviction, loss or replay.
// Not run: a parity or primary shard outage, two members away, and a capture
// while the member is away.
func erasurePartialWriteShardReturnScenario(t *testing.T, width erasureWidth) {
	run := startPartialWriteRun(t, width, 900*time.Second)
	started := run.showInterval().Observation.Query.SameIntervalSince
	state := run.partialOverwrite()
	_, left, records := run.leftOut(state)
	// Both peerings below apply the ranges only if the primary recorded them.
	run.waitPrimaryRecords(records, started)

	outage := run.leave(left, started)
	if got := outage.absent.Observation.Query.Info; !slices.Equal(got.PartialWrites, records) || got.LastUpdate != state.want.patch {
		t.Fatalf("without the member the primary's info is at %s with the records %+v; want %s and %+v", got.LastUpdate, got.PartialWrites, state.want.patch, records)
	}
	run.observe("outage", state.patched)
	const (
		absentReadIncarnation   = 12
		returnedReadIncarnation = 13
	)
	run.readVersion("read without the member", absentReadIncarnation, state.patched)

	returned := run.comeBack(outage)
	interval := returned.Observation.Query.SameIntervalSince
	writes := []shardWrite{
		{label: "full write", version: state.want.full, named: run.everyShard()},
		{label: "partial overwrite", version: state.want.patch, named: state.want.written},
	}
	primary, shards := run.capture([]pgHistoryTarget{state.fullKey, state.patchKey}, state.misses, run.facts.nonprimary)
	exact := func(int) [][]shardPartialWrite { return [][]shardPartialWrite{records} }
	run.requireShardLogs("after the return", primary, shards, state.want.object, writes, true, exact)
	run.observe("return", state.patched)
	run.readVersion("read after the return", returnedReadIncarnation, state.patched)
	if ended := run.showInterval().Observation.Query.SameIntervalSince; ended != interval {
		t.Fatalf("the PG's interval started at epoch %d when the member was back and at epoch %d after the last capture", interval, ended)
	}
	t.Logf("the PG stayed in the interval that started at epoch %d", interval)
}

// TestCephOSDErasureOptimizedK2M2PartialWriteShardReturnShardHistoryIntegration is erasurePartialWriteShardReturnScenario on optimized isa
// k=2,m=2 (four OSDs; nonprimary shard {1}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2PartialWriteShardReturnShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteShardReturnScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1PartialWriteShardReturnShardHistoryIntegration is erasurePartialWriteShardReturnScenario on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1PartialWriteShardReturnShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteShardReturnScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2PartialWriteShardReturnShardHistoryIntegration is erasurePartialWriteShardReturnScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2PartialWriteShardReturnShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteShardReturnScenario(t, erasureK4M2)
}

// shardLogRecovered restates what the pinned source leaves in the own log of
// every acting shard, the returned one included, once the PG is clean again
// after an outage of one member during which the last write was
// acknowledged, when the return's peering could not advance the returning
// shard through a partial-write range: the entry of every write, with the
// head at the last one. The first write created the head and the last one
// was the first of its interval, so both must name every shard.
func shardLogRecovered(writes []shardWrite, shards int) (shardLogState, error) {
	if len(writes) < 2 || shards < 2 || len(writes[0].named) != shards || len(writes[len(writes)-1].named) != shards {
		return shardLogState{}, fmt.Errorf("%d writes over %d shards, the first and the last of which must name every shard", len(writes), shards)
	}
	return shardLogState{Held: slices.Repeat([]bool{true}, len(writes)), Head: writes[len(writes)-1].version}, nil
}

// readVersion sends one Go read of the whole object exactly once and requires
// the expected bytes and the user version of the acknowledged write that
// produced them.
func (r *partialWriteRun) readVersion(label string, incarnation uint32, write osd.Reply) {
	r.t.Helper()
	if read := r.read(label, incarnation); read.UserVersion != write.UserVersion {
		r.t.Fatalf("%s returned user version %d; the acknowledged write's is %d", label, read.UserVersion, write.UserVersion)
	}
}

// recoveredShardLogs requires the returned shard's own log to be exactly
// what shardLogRecovered restates for the writes, every other acting shard's
// to be what shardLogExpected restates for a PG that did not peer after the
// last write, and every shard's partial-write records to be one of the lists
// records returns. A shard that stayed has every write that named it,
// received as a sub-write; a left-out shard that stayed was advanced
// through its range by the outage's peering (src/osd/PeeringState.cc
// :324-364) and so has nothing to recover from the log.
func (r *partialWriteRun) recoveredShardLogs(label string, primary pgHistorySnapshot, shards shardHistorySnapshot, object string, writes []shardWrite, returned int, records func(shard int) [][]shardPartialWrite) {
	r.t.Helper()
	for i, write := range writes {
		if _, err := writeEntry(primary.Targets[i].Locations, object, write.version); err != nil {
			r.t.Fatalf("%s, live primary, %s: %v", label, write.label, err)
		}
	}
	last := writes[len(writes)-1].version
	if primary.Head != last || primary.LogEntries != len(writes) {
		r.t.Fatalf("%s: the live primary's log holds %d entries and ends at %s, not the %d writes ending at %s", label, primary.LogEntries, primary.Head, len(writes), last)
	}
	recovered, err := shardLogRecovered(writes, r.facts.size)
	if err != nil {
		r.t.Fatal(err)
	}
	if returned < 0 || returned >= r.facts.size {
		r.t.Fatalf("returned shard %d is not a shard of the pool", returned)
	}
	for i, shard := range shards.Shards {
		role := erasureShardRole(i, r.width.k, r.facts.nonprimary)
		expected := recovered
		if i != returned {
			if expected, err = shardLogExpected(writes, i, r.facts.size, false); err != nil {
				r.t.Fatal(err)
			}
		}
		locations := make([][]pgHistoryLocation, len(writes))
		for j := range writes {
			locations[j] = shard.Targets[j].Locations
		}
		observed, err := shardLogObservation(shard, locations, object, writes, r.facts.size)
		if err != nil {
			r.t.Fatalf("%s: shard %s (osd.%d, %s) contradicts the acknowledged writes: %v", label, shard.SPG, shard.OSD, role, err)
		}
		r.t.Logf("%s: shard %s (osd.%d, %s) %s; last entry %s, last_update %s, last_complete %s, entries %+v, partial-write records %+v at epoch %d",
			label, shard.SPG, shard.OSD, role, observed, shard.LastEntry, shard.LastUpdate, shard.LastComplete, shard.Entries, shard.PartialWrites, shard.PartialWritesEpoch)
		if !reflect.DeepEqual(observed, expected) {
			r.t.Fatalf("%s: shard %s (osd.%d, %s) %s; the recovery after the writes %+v requires that it %s", label, shard.SPG, shard.OSD, role, observed, writes, expected)
		}
		if allowed := records(i); !partialWriteRecordsAmong(shard.PartialWrites, allowed...) {
			r.t.Fatalf("%s: shard %s (osd.%d, %s) holds the partial-write records %+v; want one of %+v", label, shard.SPG, shard.OSD, role, shard.PartialWrites, allowed)
		}
	}
}

// pgAbsentObservation builds one synthetic receipt of PG 3.7 without the
// member of acting position 1: recorded on acting [3 2 1 0] at epoch 25 in
// the interval that started at 24, then active on [3 NONE 1 0] at epoch 27 in
// the interval that started at 26. No daemon produced it.
func pgAbsentObservation() (pgIntervalReceipt, osdFixtureOracle) {
	_, route := pgIntervalChange()
	holed := []int32{3, crushItemNone, 1, 0}
	before, after := route, route
	before.Up, before.Acting, after.Up, after.Acting = slices.Clone(holed), slices.Clone(holed), slices.Clone(holed), slices.Clone(holed)
	before.Epoch, after.Epoch = 27, 27
	return pgIntervalReceipt{Action: "absent", Observations: 1, Settled: true, Observation: pgIntervalObservation{Before: &before, After: &after,
		Query: &pgIntervalQuery{State: "active+undersized+degraded", Epoch: 27, Up: slices.Clone(holed), Acting: slices.Clone(holed), SameIntervalSince: 26, LastEpochStarted: 27,
			Info: pgIntervalInfo{PGID: "3.7s0", Shard: 0, LastUpdate: "25'2", LastComplete: "25'2"}}}}, route
}
