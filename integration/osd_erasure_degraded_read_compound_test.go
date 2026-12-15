package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"testing"
	"time"
)

// TestCephOSDErasureOptimizedK2M2DegradedReadCompoundIntegration sends the
// read-only compounds the client admits for an erasure-coded placement to a
// degraded optimized isa k=2,m=2 PG, on the four-OSD BlueStore topology, in
// the two places a returned shard can miss a head (Ceph v20.2.4).
//
// One OSD is killed, and two heads are seeded natively while it is away: one
// in a PG where it holds data shard 1, one in a PG it leads. The norecover
// and nobackfill flags are held through the shared recovery-flag hold and the
// OSD rejoins; each PG's primary must then report the PG active and degraded
// on its full placement, the first with the returned peer's last_complete
// behind its last_update, the second with the primary's own.
//
// Degraded data shard: the primary leaves a shard whose missing set holds the
// object out of its read plan (src/osd/ECCommon.cc
// ReadPipeline::get_all_avail_shards) and decodes from parity. READ with
// READ, ASSERT_VER with READ and CMPEXT, and READ with a true CMPXATTR
// (aggregate 1) each cover data shard 1 and equal one native C read op and
// the seed. The returned peer is still behind afterwards: the reads ran on
// the degraded PG and recovered nothing.
//
// Recovering primary: the primary parks a read of a head its own shard
// misses (src/osd/PrimaryLogPG.cc do_op is_unreadable_object,
// wait_for_unreadable_object) and recovers that object at once
// (maybe_kick_recovery), which the held flags do not stop; the requeued
// vector runs once. READ with READ gets one attempt-0 reply equal to the
// seed, its own entry in the primary's op history shows
// "waiting for missing object" before "started", and the primary's own
// last_complete has caught up with its last_update while the flags are still
// held. The native C read op runs afterwards.
//
// After the flags are cleared and every PG is clean, a fresh session reads
// both heads, and the native heads (bytes, version, mtime, xattrs) are those
// seeded.
//
// Not verified: other EC widths, a non-optimized pool, a parity shard
// missing, and a read that races the on-demand recovery's push.
//
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-4.osd-profile-replicated-pg-v8.t-osderasureoptimizedk2m2degradedreadcompound key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
//fixture:isolated kills and restarts an OSD and sets norecover/nobackfill; restart waits osd-ready clean
func TestCephOSDErasureOptimizedK2M2DegradedReadCompoundIntegration(t *testing.T) {
	r := startECEpochRun(t, erasureK2M2, 8*time.Minute)
	ctx := r.ctx
	chunk := r.facts.chunk
	size := 2 * 2 * chunk
	if size > 64<<10 || chunk < 16 {
		t.Fatalf("a two-stripe head of %d-byte chunks does not fit the native read-op bound", chunk)
	}
	// Choose the OSD and two names: one whose PG it holds as data shard 1,
	// one whose PG it leads.
	var victim int32 = -1
	var shardName, primaryName string
	for _, id := range r.facts.owned {
		shardName, primaryName = "", ""
		for i := 0; i < 200 && (shardName == "" || primaryName == ""); i++ {
			name := fmt.Sprintf("ec-degraded-read-%d", i)
			p := r.place(name)
			if shardName == "" && p.Acting[1] == id && p.PrimaryID != id {
				shardName = name
			} else if primaryName == "" && p.PrimaryID == id && p.Shard == 0 {
				primaryName = name
			}
		}
		if shardName != "" && primaryName != "" {
			victim = id
			break
		}
	}
	if victim < 0 {
		t.Fatal("no OSD both holds data shard 1 of one PG and leads another among 200 names")
	}
	shardRoute, shardSince := r.healthy(shardName)
	primaryRoute, primarySince := r.healthy(primaryName)
	t.Logf("osd.%d: shard 1 of %s (%s), primary of %s (%s)", victim, shardRoute.PGID, shardName, primaryRoute.PGID, primaryName)

	outage := r.kill(victim)
	shardAway := r.waitState("active without data shard 1", shardName, func(o pgIntervalObservation) error {
		return o.activeWithout(shardRoute, []int{1}, shardSince)
	})
	_, primaryAwaySince := r.awaitReplacement(primaryName, primaryRoute, primarySince)
	seed := func(name string, label byte) readCompoundModel {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i*31) ^ label
		}
		return seedReadCompound(t, ctx, 1, name, data, map[string][]byte{"a": []byte("alpha"), "b": {0, 255, label}}, nil)
	}
	models := map[string]readCompoundModel{shardName: seed(shardName, 's'), primaryName: seed(primaryName, 'p')}

	recovery := newRecoveryFlagHold(t)
	recovery.hold(ctx)
	r.start(outage)
	returned := fmt.Sprintf("%d(1)", victim)
	behind := func(o pgIntervalObservation) (bool, error) {
		for _, peer := range o.Query.Peers {
			if peer.Peer == returned {
				return peer.LastComplete != peer.LastUpdate, nil
			}
		}
		return false, fmt.Errorf("the primary lists no peer %s: %+v", returned, o.Query.Peers)
	}
	shardSeen := r.waitState("degraded on the returned data shard", shardName, func(o pgIntervalObservation) error {
		if err := o.degradedOn(shardRoute, shardAway.Query.SameIntervalSince); err != nil {
			return err
		}
		if missing, err := behind(o); err != nil || !missing {
			return fmt.Errorf("the returned shard is not behind: %v", err)
		}
		return nil
	})
	primarySeen := r.waitState("degraded on the returned primary", primaryName, func(o pgIntervalObservation) error {
		// The restarted primary listens on a new address; the rest of the
		// placement must be the recorded one.
		origin := primaryRoute
		if o.Before != nil {
			origin.Address = o.Before.Address
		}
		if err := o.degradedOn(origin, primaryAwaySince); err != nil {
			return err
		}
		if o.Query.Info.LastComplete == o.Query.Info.LastUpdate {
			return fmt.Errorf("the returned primary's own last_complete %s is its last_update", o.Query.Info.LastComplete)
		}
		return nil
	})
	shardNow, primaryNow := *shardSeen.Before, *primarySeen.Before

	t.Run("degraded-data-shard-decoded", func(t *testing.T) {
		model := models[shardName]
		o := mutationConnection(t, r.c, ctx, shardNow)
		defer cleanuptest.Close(o)
		for _, tc := range []struct {
			name string
			ops  []readCompoundOp
			code int32
		}{
			{"read-read", []readCompoundOp{rcRead(0, uint64(size/2)), rcRead(uint64(size/2), uint64(size/2))}, 0},
			{"assert-read-cmpext", []readCompoundOp{rcAssert(model.version), rcRead(0, uint64(size)), rcCmpExt(uint64(chunk), model.data[chunk:chunk+16])}, 0},
			{"read-cmpxattr-true", []readCompoundOp{rcRead(uint64(chunk), uint64(chunk)), rcCmpXattr("a", osd.XattrEqual, []byte("alpha"))}, 1},
		} {
			reply, err := o.Request(ctx, r.request(shardNow, opsOf(tc.ops)...))
			native := nativeReadCompoundRun(t, ctx, 1, shardName, tc.ops)
			t.Logf("%s: Go %s; native aggregate %d", tc.name, rcSummary(tc.ops, reply), native.Native.Aggregate)
			checkReadCompound(t, tc.name, tc.ops, tc.code, -1, model, reply, err, native)
		}
		r.heldThrough("the degraded reads", shardName, shardNow)
		if after := r.state(shardName); after.Query == nil {
			t.Fatal("no pg query after the degraded reads")
		} else if missing, err := behind(after); err != nil || !missing {
			t.Fatal("the returned shard caught up during the reads; they were not degraded reads", err)
		}
	})
	t.Run("recovering-primary-parks-then-runs", func(t *testing.T) {
		model := models[primaryName]
		ops := []readCompoundOp{rcRead(0, uint64(size/2)), rcRead(uint64(size/2), uint64(size/2))}
		o := mutationConnection(t, r.c, ctx, primaryNow)
		defer cleanuptest.Close(o)
		call, stop := context.WithTimeout(ctx, 90*time.Second)
		reply, err := o.Request(call, r.request(primaryNow, opsOf(ops)...))
		stop()
		// The native read runs only now: before the Go read it would have
		// started the on-demand recovery itself.
		native := nativeReadCompoundRun(t, ctx, 1, primaryName, ops)
		t.Logf("Go %s; native aggregate %d", rcSummary(ops, reply), native.Native.Aggregate)
		checkReadCompound(t, "parked-read-read", ops, 0, -1, model, reply, err, native)
		op := historicOp(t, ctx, primaryNow.ID, primaryName, reply.Submission)
		if err := parkedThenRun(op.Events, false); err != nil {
			t.Fatalf("osd.%d %s: %v", primaryNow.ID, op.Description, err)
		}
		r.heldThrough("the parked read", primaryName, primaryNow)
		after := r.state(primaryName)
		if after.Query == nil || after.Query.Info.LastComplete != after.Query.Info.LastUpdate {
			t.Fatal("the primary did not recover its own shard of the head while the flags were held", after.Query)
		}
		t.Logf("osd.%d parked %s (%q) and recovered its shard on demand: last_complete %s, state %s", primaryNow.ID, op.Reqid, op.Events, after.Query.Info.LastComplete, after.Query.State)
	})
	if t.Failed() {
		return
	}
	recovery.release(ctx)
	r.clean()
	for name, model := range models {
		route := r.place(name)
		o := mutationConnection(t, r.c, ctx, route)
		reply, err := o.Request(ctx, r.request(route, rcRead(0, uint64(size)).op, rcAssert(model.version).op))
		_ = o.Close()
		if err != nil || reply.Code != 0 || !bytes.Equal(reply.Operations[0].Data, model.data) {
			t.Fatal("a fresh session does not read the seeded head", name, reply.Code, err)
		}
		if after := poolObserve(t, ctx, 1, name, "", ""); after.Code != 0 || after.Version != model.version || !bytes.Equal(after.Data, model.data) || after.Seconds != model.seconds || after.Nanos != model.nanos ||
			!sameXattrMaps(rcNativeAttrs(after.Attributes), model.attrs) {
			t.Fatal("the reads changed the native head", name)
		}
	}
}

func opsOf(ops []readCompoundOp) []osd.Operation {
	out := make([]osd.Operation, len(ops))
	for i, op := range ops {
		out[i] = op.op
	}
	return out
}
