package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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

// checkClusterMaps raises the epoch until it saw a map pass each way between
// osd.0 and the Go OSD r: osd.0 applied a map that the Go OSD sent, and the Go
// OSD received one that osd.0 sent.
//
// Each MON tells one OSD at random about a new epoch, so it can overtake the map
// of the Go OSD. Such a round shows nothing and another one follows. A MON picks
// among the OSDs that are connected to it, so both OSDs must use the same MON:
// alone on its MON, osd.0 is told in every round. A map that osd.0 does not
// receive is a failure. While held names an old epoch, osd.0 learns from
// heartbeats that the Go OSD needs maps.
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
			sent = shareApplied(t, ctx, dir, r.id, before+1, share.NewestMap, status)
			if !sent {
				t.Logf("map round %d: the MON was faster than the Go share", i)
			}
			continue
		}
		// Nothing but osd.0 can deliver this epoch on the cluster session.
		// osd.0 may still have to learn of it.
		if !received {
			received = receiveClusterMaps(t, ctx, r, epoch)
		}
	}
	if !received || !sent {
		t.Fatalf("map receipt %v, stock catch-up %v", received, sent)
	}
}

// monitorOfStockOSD returns the one of seeds that reaches the MON to which osd.0
// is connected. The stock OSD keeps the first MON that answers it, which can be
// any of them.
func monitorOfStockOSD(t *testing.T, ctx context.Context, admin *control.Client, seeds []string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var name string
	waitFor(t, ctx, "osd.0 to be connected to one MON", func() bool {
		var names []string
		for _, member := range admin.Snapshot().Monitor.Members {
			result, err := admin.MonTellTo(ctx, member.Name, ceph.Command{JSON: []byte(`{"prefix":"sessions","format":"json"}`)})
			var sessions []struct {
				Name string `json:"name"`
				Open bool   `json:"open"`
			}
			if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &sessions) != nil {
				t.Fatalf("MON %s sessions: code %d %q %v", member.Name, result.Code, result.Message, err)
			}
			for _, s := range sessions {
				if s.Open && s.Name == "osd.0" {
					names = append(names, member.Name)
				}
			}
		}
		if len(names) != 1 {
			return false
		}
		name = names[0]
		return true
	})
	for _, seed := range seeds {
		if endpoint, _, _ := strings.Cut(strings.TrimPrefix(seed, "v2:"), "/"); monNameOf(t, ctx, admin, endpoint) == name {
			t.Logf("osd.0 is connected to MON %s", name)
			return seed
		}
	}
	t.Fatalf("no seed of %v reaches MON %s", seeds, name)
	return ""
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

// shareApplied waits until osd.0 handled maps first to last from OSD id and
// reached the last epoch. It reports false if osd.0 already had one of them.
func shareApplied(t *testing.T, ctx context.Context, dir string, id int32, first, last uint32, epoch func() uint32) bool {
	for deadline := time.Now().Add(10 * time.Second); ; {
		if err := testcluster.RequestControl(ctx, dir, "osd-role-map-log", "osd-role-map-log-completed", "share", "0", fmt.Sprint(id), fmt.Sprint(first), fmt.Sprint(last)); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dir, "osd-role-map-log.json"))
		var result struct {
			Admitted                bool
			Received, Applied, Late int
		}
		if err != nil || json.Unmarshal(data, &result) != nil || !result.Admitted {
			t.Fatal(err, string(data))
		}
		t.Logf("osd.0 map %d..%d %s", first, last, data)
		if result.Late > 0 {
			return false
		}
		if result.Applied > 0 && epoch() >= last {
			return true
		}
		if !pollAgainOrFail(t, ctx, deadline, 250*time.Millisecond, "Go share") {
			t.Fatalf("stock OSD did not apply the Go share %d..%d: received %d, applied %d", first, last, result.Received, result.Applied)
		}
	}
}
