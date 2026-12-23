package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	client "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func checkClusterMaps(t *testing.T, ctx context.Context, admin *control.Client, dir, pool string, r *peeringReplica, held *atomic.Uint32) {
	observer, err := client.Open(ctx, admin, stockPublicTarget(t, ctx, admin))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(observer)
	status := func() uint32 {
		result, err := observer.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		var s struct {
			Newest uint32 `json:"newest_map,string"`
		}
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &s) != nil || s.Newest == 0 {
			t.Fatalf("stock status %v %d %s", err, result.Code, result.Data)
		}
		return s.Newest
	}
	defer osdRoleConfig(t, ctx, admin, "osd.0", "debug_ms", "1")()
	defer osdRoleConfig(t, ctx, admin, "osd.0", "debug_osd", "3")()
	bump := func(i int) uint32 {
		old := osdRoleDump(t, ctx, admin).Epoch
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application set", "pool": pool, "app": "rados", "key": "share", "value": strconv.Itoa(i)})
		r.maps.until(t, 15*time.Second, "MON map update", func() bool { return r.maps.top > old })
		return r.maps.newest()
	}
	held.Store(r.maps.newest())
	defer held.Store(0)
	var received, sent bool
	for i := 1; i <= 24 && (!received || !sent); i++ {
		epoch := bump(i)
		before := status()
		t.Logf("map round %d MON %d stock %d", i, epoch, before)
		if before < epoch && !sent {
			share, ok := r.maps.share(before)
			if !ok {
				t.Fatal("incomplete map range", before, epoch)
			}
			r.mu.Lock()
			peer, gen := r.activePeer, r.generation
			r.mu.Unlock()
			if _, err := peer.Send(ctx, gen, osd.ClusterOutbound{MapShare: &share}); err != nil {
				t.Fatal(err)
			}
			for end := time.Now().Add(10 * time.Second); time.Now().Before(end); {
				if status() >= epoch && mapApplied(t, ctx, dir, r.id, before+1, share.NewestMap) {
					sent = true
					break
				}
				time.Sleep(250 * time.Millisecond)
			}
			if !sent {
				t.Fatal("stock OSD did not apply the Go share", before, share.NewestMap)
			}
		}
		if !received && before >= epoch {
			received = receiveClusterMaps(t, ctx, r, epoch)
		}
	}
	if !received || !sent {
		t.Fatalf("map receipt %v, stock catch-up %v", received, sent)
	}
}

func receiveClusterMaps(t *testing.T, ctx context.Context, r *peeringReplica, epoch uint32) bool {
	timer := time.NewTimer(8 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return false
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case m := <-r.shares:
			batch := m.OSDMap
			if batch.FSID != r.maps.fsid {
				t.Fatal("foreign cluster map")
			}
			if batch.NewestMap < epoch {
				continue
			}
			found := false
			for kind, blobs := range map[string][]cephmaps.OSDBlob{"OSDMap": batch.FullMaps, "OSDMap::Incremental": batch.IncrementalMaps} {
				for _, b := range blobs {
					var result struct{ Epoch uint32 }
					nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "maps", "kind": kind, "blob": b.Data}, &result)
					if b.Epoch != result.Epoch {
						t.Fatalf("%s epoch %d, native %d", kind, b.Epoch, result.Epoch)
					}
					found = found || b.Epoch == epoch
				}
			}
			if found {
				t.Logf("stock cluster map epoch %d verified by ceph-dencoder", epoch)
				return true
			}
		}
	}
}

func mapApplied(t *testing.T, ctx context.Context, dir string, id int32, first, last uint32) bool {
	if err := testcluster.RequestControl(ctx, dir, "osd-role-map-log", "osd-role-map-log-completed", "share", "0", fmt.Sprint(id), fmt.Sprint(first), fmt.Sprint(last)); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "osd-role-map-log.json"))
	var result struct {
		Admitted          bool
		Received, Applied int
	}
	if err != nil || json.Unmarshal(data, &result) != nil || !result.Admitted {
		t.Fatal(err, string(data))
	}
	t.Logf("osd.0 map %d..%d %s", first, last, data)
	return result.Received > 0 && result.Applied > 0
}
