package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestCephClientPrimaryOverrideIntegration checks a new MON and OSD
// connection while the balancer's primary override is in force. Reef
// introduced the command and the corresponding OSDMap fields.
//
//spec:live Messenger/CephX
//ceph:cluster since=18 osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8
//scenario:covers CLIENT to MON/MGR
//scenario:covers CLIENT to OSD
func TestCephClientPrimaryOverrideIntegration(t *testing.T) {
	testcluster.NeedsCeph(t, 18)
	withPrimaryOverride(t, func(ctx context.Context, _ *control.Client, target osd.Target, epoch uint32) {
		options := integrationOptions(t)
		options.EnableOSD = true
		options.OSDProfile = control.OSDProfileReplicatedPG
		c, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal("new MON session", err)
		}
		defer cleanuptest.Close(c)
		o, err := osd.Open(ctx, c, target)
		if err != nil {
			t.Fatal("new OSD session", err)
		}
		defer cleanuptest.Close(o)
		result, err := o.Command(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		var status struct {
			ID     *int32      `json:"whoami"`
			Newest json.Number `json:"newest_map"`
		}
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &status) != nil || status.ID == nil || *status.ID != target.ID {
			t.Fatal("primary status", err, result.Code)
		}
		if latest, err := status.Newest.Int64(); err != nil || latest < int64(epoch) {
			t.Fatal("OSD did not receive the override", latest, epoch, err)
		}
	})
}

func withPrimaryOverride(t *testing.T, check func(context.Context, *control.Client, osd.Target, uint32)) {
	t.Helper()
	if !nativeProfile().blueStore("3") || nativeProfile().OSDProfile != "replicated-pg-v8" {
		t.Skip("needs three replicated OSDs")
	}
	admin, _, base, _ := replicatedPGFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if len(base.Acting) != 3 || base.Acting[0] != base.ID {
		t.Fatal("missing native acting set")
	}
	id := base.Acting[1]
	dump := func(ctx context.Context, installed bool) uint32 {
		var d struct {
			Epoch   uint32 `json:"epoch"`
			Entries []struct {
				PG string `json:"pgid"`
				ID *int32 `json:"primary_osd"`
			} `json:"pg_upmap_primaries"`
		}
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &d); err != nil || d.Epoch == 0 || d.Entries == nil {
			t.Fatal("native overrides", err)
		}
		if installed {
			if len(d.Entries) != 1 || d.Entries[0].PG != base.PGID || d.Entries[0].ID == nil || *d.Entries[0].ID != id {
				t.Fatal("unexpected primary override", d)
			}
		} else if len(d.Entries) != 0 {
			t.Fatal("unexpected overrides", d)
		}
		return d.Epoch
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd set-require-min-compat-client", "version": "reef", "yes_i_really_mean_it": true})
	before := dump(ctx, false)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap-primary", "pgid": base.PGID, "id": id})
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd rm-pg-upmap-primary", "pgid": base.PGID})
		dump(cleanup, false)
	}()
	epoch := dump(ctx, true)
	checkPrimaryMaps(t, ctx, admin, base, id, before, epoch)
	fresh := replicatedPGNative(t, ctx, base.Name).Placement
	if fresh.ID != id || fresh.Epoch < epoch {
		t.Fatal("native primary did not move", fresh.ID, id, fresh.Epoch, epoch)
	}
	check(ctx, admin, osd.Target{ID: id, Address: fresh.Address}, epoch)
}

// The last fields of the client section in OSDMap.cc are the new
// primary map and, only for an incremental, the set of removed overrides.
func checkPrimaryMaps(t *testing.T, ctx context.Context, c *control.Client, base osdFixtureOracle, id int32, before, epoch uint32) {
	t.Helper()
	var want wire.Encoder
	want.U32(1)
	want.U8(1)
	want.U64(uint64(base.Pool))
	want.U32(base.PG)
	want.U32(^uint32(0))
	want.U32(uint32(id))
	for _, inc := range []bool{false, true} {
		req := osd.MapRequest{FullFirst: epoch, FullLast: epoch}
		version := uint8(10)
		if inc {
			req = osd.MapRequest{IncrementalFirst: before + 1, IncrementalLast: epoch}
			version--
			want.U32(0)
		}
		b, err := osd.RequestMaps(ctx, c, req)
		if err != nil || b.Version != 4 || b.CompatVersion != 3 || b.FSID != c.Snapshot().FSID {
			t.Fatal("override maps", err)
		}
		blobs := b.FullMaps
		if inc {
			blobs = b.IncrementalMaps
		}
		found := false
		for _, blob := range blobs {
			v, outer := wire.NewDecoder(blob.Data).Struct(8)
			client, body := outer.Struct(10)
			if v != 8 || client != version || body.Err() != nil {
				t.Fatal("nested versions", v, client, body.Err())
			}
			if bytes.HasSuffix(body.Raw(uint32(body.Remaining())), want.Data) {
				t.Logf("primary %s -> osd.%d in epoch %d incremental=%t client v%d", base.PGID, id, blob.Epoch, inc, client)
				found = true
			}
		}
		if !found {
			t.Fatal("missing primary override in MON maps", inc, before, epoch)
		}
	}
}
