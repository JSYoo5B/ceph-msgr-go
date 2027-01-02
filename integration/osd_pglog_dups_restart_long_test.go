package integration_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// persistedPGLog retains every dumped field, including signed result codes,
// extra-request overrides and op_returns. UseNumber avoids rounding large
// integers; maps disregard object-key order but preserve absent versus explicit
// zero/null/empty fields and array order. The identity parser remains a separate
// structural check, not a lossless representation of persisted request results.
// Ceph v20.2.4 src/osd/osd_types.cc pg_log_entry_t::dump/pg_log_dup_t::dump;
// src/osd/PGLog.h IndexedLog::get_request returns the stored code/op_returns.
func persistedPGLog(raw []byte) (map[string]any, error) {
	var document struct {
		Log map[string]any `json:"pg_log_t"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&document); err != nil {
		return nil, err
	}
	if document.Log == nil {
		return nil, fmt.Errorf("missing persisted pg_log_t")
	}
	return document.Log, nil
}

// persistedDupRestart compares independent store copies, not the live duplicate
// index. No write or resubmission is allowed between these two captures.
func persistedDupRestart(before, after shardHistorySnapshot) error {
	if !before.Complete || !after.Complete || !before.AllActingShards || !after.AllActingShards || len(before.Failures)+len(after.Failures) != 0 || before.PGID != after.PGID || !slices.Equal(before.Acting, after.Acting) || len(before.Acting) != 4 || len(before.Shards) != 4 || len(after.Shards) != 4 || after.IntervalSince <= before.IntervalSince || after.Before.Epoch <= before.After.Epoch {
		return fmt.Errorf("restart did not retain the four-shard PG in a newer interval")
	}
	for i, a := range after.Shards {
		b := before.Shards[i]
		if !a.Complete || !b.Complete || len(a.Failures)+len(b.Failures) != 0 || a.Index != i || b.Index != i || a.OSD != after.Acting[i] || b.OSD != before.Acting[i] || a.Index != b.Index || a.OSD != b.OSD || a.SPG != b.SPG || a.Head != b.Head || a.Tail != b.Tail || a.LogEntries != b.LogEntries || a.DupEntries != b.DupEntries || a.ExtraReqidEntries != b.ExtraReqidEntries {
			return fmt.Errorf("shard %d identity or history boundary changed", i)
		}
		var parsed [2]map[string]any
		for j, shard := range []shardHistoryShard{b, a} {
			raw, err := base64.StdEncoding.DecodeString(shard.Raw)
			if err != nil {
				return err
			}
			head, tail, _, err := parsePGLogRecords(raw)
			if err != nil {
				return err
			}
			if head != shard.Head || tail != shard.Tail {
				return fmt.Errorf("shard %d raw boundary differs", i)
			}
			parsed[j], err = persistedPGLog(raw)
			if err != nil {
				return err
			}
		}
		if !reflect.DeepEqual(parsed[0], parsed[1]) {
			return fmt.Errorf("shard %d persisted request records changed", i)
		}
	}
	return nil
}

func dupRestartBoot(before, after osdMapState) error {
	if before.OSD != after.OSD || !before.Up || !before.In || !after.Up || !after.In || after.Epoch <= before.Epoch || after.UpFrom <= before.Epoch || after.UpFrom > after.Epoch {
		return fmt.Errorf("OSD restart not independently observed: before %+v after %+v", before, after)
	}
	return nil
}

// Both checkpoints stop all four owned OSDs before starting any, so no live
// survivor supplies the old duplicate index. Fresh store copies after peering
// must preserve the exact persisted records. This does not inspect the rebuilt
// live nonprimary index or resubmit a request after restart. Both phases use
// optimized isa k=2,m=2 and deliberately lowered PG-log bounds. K is the
// known APPEND; P is COPY_FROM2 with source request S at the same version.
// Before restart each store holds P alone at that shared duplicate key.
// Independent native reads and fresh Go reads of source, destination, known
// APPEND and filler objects must retain their bytes and user versions.
// Cleanup restores all OSDs, the original bounds, and removes owned pools.
// The receipts are published only after those cleanup verdicts. No default
// retention bound, crash durability, or request replay after reboot is claimed.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2DupHistoryRestartIntegration(t *testing.T) {
	requireDupHistory(t, &erasureK2M2)
	for _, evicted := range []bool{false, true} {
		if !t.Run(fmt.Sprintf("evicted-%t", evicted), func(t *testing.T) {
			checkpoint := &dupHistoryCheckpoint{}
			complete, recovered := false, false
			proof := map[string]any{"evicted": evicted}
			publishAfterCleanups(t, func() {
				if !complete || !recovered || !checkpoint.boundsRestored || !checkpoint.poolsRemoved {
					t.Error("restart checkpoint or owned cleanup incomplete")
				}
				proof["complete"], proof["daemons_recovered"], proof["bounds_restored"], proof["pools_removed"] = complete, recovered, checkpoint.boundsRestored, checkpoint.poolsRemoved
				raw, err := json.MarshalIndent(proof, "", "  ")
				if err == nil {
					err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), fmt.Sprintf("osd-dups-restart-%t.json", evicted)), append(raw, '\n'))
				}
				if err != nil {
					t.Error(err)
				}
				t.Logf("restart cleanup: daemons=%t bounds=%t pools=%t", recovered, checkpoint.boundsRestored, checkpoint.poolsRemoved)
			})
			checkpoint.run = func(r *dupHistoryRun, sourceConn *osd.Connection, base osdFixtureOracle, before shardHistorySnapshot, targets []pgHistoryTarget, phase bool) bool {
				if phase != evicted {
					return false
				}
				dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
				states := make(map[int32]osdMapState)
				state := func(id int32) osdMapState {
					var result struct {
						State *osdMapState `json:"osd_state"`
					}
					nativePoolResult(t, r.ctx, "osdstate", map[string]any{"osd": id}, &result)
					if result.State == nil || result.State.OSD != id {
						t.Fatal("missing native OSD state", id)
					}
					return *result.State
				}
				objects := []struct {
					slot   int
					name   string
					before nativeXattrSnapshot
				}{
					{slot: 1, name: "dup-history-source", before: nativeXattrSnapshot{}}, {slot: 2, name: "dup-history-known", before: nativeXattrSnapshot{}},
					{slot: 2, name: "dup-history-copy", before: nativeXattrSnapshot{}}, {slot: 2, name: "dup-history-filler", before: nativeXattrSnapshot{}},
				}
				for i := range objects {
					o := &objects[i]
					o.before = poolObserve(t, r.ctx, o.slot, o.name, "", "")
					if o.before.Code != 0 {
						t.Fatal("pre-restart readback", o.name)
					}
				}
				for _, id := range before.Acting {
					states[id] = state(id)
				}
				stopped := map[int32]bool{}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
					defer cancel()
					for _, id := range before.Acting {
						if stopped[id] {
							if err := testcluster.ControlDaemon(ctx, dir, "start", "osd", fmt.Sprint(id)); err != nil {
								t.Error(err)
							} else {
								stopped[id] = false
							}
						}
					}
					if err := testcluster.ControlDaemon(ctx, dir, "verify", "osd-ready", "clean"); err != nil {
						t.Error(err)
						return
					}
					fresh := nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true})
					publishReplicaOSDRouting(t, dir, adoptMutationPlacement(t, base, fresh.Placement))
					recovered = true
				})
				if err := sourceConn.Close(); err != nil {
					t.Fatal(err)
				}
				if err := r.conn.Close(); err != nil {
					t.Fatal(err)
				}
				for _, id := range before.Acting {
					stopped[id] = true
					if err := testcluster.ControlDaemon(r.ctx, dir, "stop", "osd", fmt.Sprint(id)); err != nil {
						t.Fatal(err)
					}
				}
				for _, id := range before.Acting {
					if err := testcluster.ControlDaemon(r.ctx, dir, "start", "osd", fmt.Sprint(id)); err != nil {
						t.Fatal(err)
					}
					stopped[id] = false
				}
				if err := testcluster.ControlDaemon(r.ctx, dir, "verify", "osd-ready", "clean"); err != nil {
					t.Fatal(err)
				}
				boots := make(map[int32][2]osdMapState)
				for _, id := range before.Acting {
					after := state(id)
					boots[id] = [2]osdMapState{states[id], after}
					if err := dupRestartBoot(states[id], after); err != nil {
						t.Fatal(err)
					}
					t.Logf("restart osd.%d: up_from %d -> %d, map %d -> %d", id, states[id].UpFrom, after.UpFrom, states[id].Epoch, after.Epoch)
				}
				proof["osd_boots"] = boots
				fresh := poolPlace(t, r.ctx, r.slot, r.route.Name, "")
				if fresh.Pool != r.route.Pool || fresh.Hash != r.route.Hash || fresh.PGID != r.route.PGID || fresh.PrimaryID != r.route.PrimaryID || fresh.Shard != r.route.Shard || !slices.Equal(fresh.Acting, r.route.Acting) || !slices.Equal(fresh.Up, r.route.Up) || fresh.Epoch <= r.epoch {
					t.Fatal("restart changed object or final placement")
				}
				after := shardPGHistory(t, r.ctx, r.slot, "dup-history-filler", fresh, targets, nil)
				if err := persistedDupRestart(before, after); err != nil {
					t.Fatal(err)
				}
				digests := map[string][2]string{}
				for _, o := range objects {
					native := poolObserve(t, r.ctx, o.slot, o.name, "", "")
					digests[o.name] = [2]string{nativeDigest(o.before), nativeDigest(native)}
					if !sameNative(native, o.before) {
						t.Fatal("native object changed after restart", o.name)
					}
					route := poolPlace(t, r.ctx, o.slot, o.name, "")
					conn := mutationConnection(t, r.c, r.ctx, route)
					reply, err := conn.Request(r.ctx, r.request(route, osd.Operation{Code: osd.Read, Length: uint64(len(native.Data))}))
					_ = conn.Close()
					if err != nil || reply.Code != 0 || reply.UserVersion != native.Version || len(reply.Operations) != 1 || !slices.Equal(reply.Operations[0].Data, native.Data) {
						t.Fatal("fresh Go read differs from native", o.name, err)
					}
					if !sameNative(poolObserve(t, r.ctx, o.slot, o.name, "", ""), native) {
						t.Fatal("readback changed object", o.name)
					}
				}
				proof["pg"], proof["epochs"], proof["intervals"] = after.PGID, [2]uint32{before.After.Epoch, after.Before.Epoch}, [2]uint32{before.IntervalSince, after.IntervalSince}
				var shards []map[string]any
				for i, a := range after.Shards {
					b := before.Shards[i]
					raw, _ := base64.StdEncoding.DecodeString(a.Raw)
					records, err := persistedPGLog(raw)
					if err != nil {
						t.Fatal(err)
					}
					shards = append(shards, map[string]any{"osd": a.OSD, "spg": a.SPG, "head": a.Head, "tail": a.Tail, "before_sha256": b.SHA256, "after_sha256": a.SHA256, "records": records})
				}
				proof["shards"], proof["object_digests"] = shards, digests
				complete = true
				return true
			}
			dupHistoryScenario(t, &erasureK2M2, checkpoint)
		}) {
			return
		}
	}
}
