package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestCephClientMapFlagsIntegration changes two disposable pools, then compares
// full and changed pool records with osd dump at each wire epoch. Fresh OSD
// sessions request a recent epoch and an epoch below the trim boundary.
//
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-1.osd-profile-replicated-pg-v8.t-clientmapflags key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=1 osd_profile=replicated-pg-v8
//scenario:covers CLIENT to MON/MGR
//scenario:covers CLIENT to OSD
//fixture:isolated requires trimmed history and changes HASHPSPOOL on owned pools
func TestCephClientMapFlagsIntegration(t *testing.T) {
	c, _, base, data := replicatedPGFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1, 2)
	set := func(slot int, on bool) {
		adminCommand(t, ctx, c, map[string]any{
			"prefix": "osd pool set", "pool": "ceph-msgr-owned-pool-" + strconv.Itoa(slot),
			"var": "hashpspool", "val": strconv.FormatBool(on), "yes_i_really_mean_it": true,
		})
	}
	set(2, false)
	before := mapFlagDump(t, ctx, c, 0).Epoch
	set(1, false)
	set(2, true)
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if err := testcluster.ControlDaemon(ctx, dir, "verify", "osd-epoch", "advance "+strconv.Itoa(int(base.ID))); err != nil {
		t.Fatal(err)
	}
	full, err := osd.RequestMaps(ctx, c, osd.MapRequest{})
	if err != nil || len(full.FullMaps) != 1 {
		t.Fatal("MON full", err)
	}
	inc, err := osd.RequestMaps(ctx, c, osd.MapRequest{IncrementalFirst: before + 1, IncrementalLast: full.FullMaps[0].Epoch})
	if err != nil {
		t.Fatal(err)
	}
	want := map[int64]bool{pools.ids[1]: false, pools.ids[2]: true}
	check := func(source string, b osd.MapBatch, incremental bool) {
		t.Helper()
		t.Logf("%s incremental=%t envelope=%d/%d bounds=%d..%d", source, incremental, b.Version, b.CompatVersion, b.OldestMap, b.NewestMap)
		if b.Version != 4 || b.CompatVersion != 3 || b.FSID != c.Snapshot().FSID || b.OldestMap == 0 || b.NewestMap <= before {
			t.Error("unexpected map envelope")
		}
		blobs := b.FullMaps
		if incremental {
			blobs = b.IncrementalMaps
		}
		seen := map[int64]bool{}
		for _, blob := range blobs {
			flags := mapFlagRecords(t, blob, source, incremental)
			dump := mapFlagDump(t, ctx, c, blob.Epoch)
			for _, pool := range dump.Pools {
				hash, ok := want[pool.ID]
				if !ok {
					continue
				}
				got, present := flags[pool.ID]
				if !present {
					continue
				}
				if pool.Flags == nil {
					t.Fatal("missing dump flags", pool.ID)
				}
				t.Logf("%s epoch=%d pool=%d wire=%#x dump=%#x", source, blob.Epoch, pool.ID, got, *pool.Flags)
				if got != *pool.Flags {
					t.Error("pool flags differ")
				}
				if (*pool.Flags&1 != 0) == hash {
					seen[pool.ID] = true
				}
			}
		}
		if len(seen) != len(want) {
			t.Fatal("missing changed pools", source, incremental, seen)
		}
	}
	check("MON", full, false)
	check("MON", inc, true)
	check("OSD", staleMapRead(t, ctx, c, base, data, before), true)
	check("OSD", trimmedMapRead(t, ctx, c, base, data, full.FullMaps[0].Epoch), false)
}

// The stock OSD starts a gap reply with the full map at the trim
// boundary. The fixture pins that boundary before the owned pools exist.
func trimmedMapRead(t *testing.T, ctx context.Context, c *control.Client, base osdFixtureOracle, data []byte, epoch uint32) osd.MapBatch {
	t.Helper()
	cmd, _ := json.Marshal(map[string]any{
		"prefix": "config set", "var": "mon_osd_force_trim_to", "val": []string{strconv.Itoa(int(epoch))},
	})
	for _, m := range c.Snapshot().Monitor.Members {
		r, err := c.MonTellTo(ctx, m.Name, ceph.Command{JSON: cmd})
		if err != nil || r.Code != 0 {
			t.Fatal("advance fixture trim boundary", r.Message, err)
		}
	}
	// Retain the fixture minimum of five newer epochs and finish with noout cleared.
	for i := 0; i < 6; i++ {
		changeMonMapOnce(t, ctx, c, i%2 == 0)
	}
	for {
		b, err := osd.RequestMaps(ctx, c, osd.MapRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if b.OldestMap >= epoch {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	// Publish the new trim boundary to the OSD after the MON has trimmed.
	changeMonMapOnce(t, ctx, c, true)
	changeMonMapOnce(t, ctx, c, false)
	if err := testcluster.ControlDaemon(ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "verify", "osd-epoch", "advance "+strconv.Itoa(int(base.ID))); err != nil {
		t.Fatal(err)
	}
	return staleMapRead(t, ctx, c, base, data, 1)
}

type flagDump struct {
	Epoch uint32 `json:"epoch"`
	Pools []struct {
		ID    int64   `json:"pool"`
		Flags *uint64 `json:"flags"`
	} `json:"pools"`
}

func mapFlagDump(t *testing.T, ctx context.Context, c *control.Client, epoch uint32) flagDump {
	t.Helper()
	cmd := map[string]any{"prefix": "osd dump", "format": "json"}
	if epoch != 0 {
		cmd["epoch"] = epoch
	}
	var dump flagDump
	if err := json.Unmarshal(adminCommand(t, ctx, c, cmd), &dump); err != nil || dump.Epoch == 0 || epoch != 0 && dump.Epoch != epoch {
		t.Fatal("native dump epoch", epoch, dump.Epoch, err)
	}
	return dump
}

func staleMapRead(t *testing.T, ctx context.Context, c *control.Client, base osdFixtureOracle, data []byte, epoch uint32) osd.MapBatch {
	t.Helper()
	o := replicatedPGConnection(t, c, ctx, base)
	defer cleanuptest.Close(o)
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req := replicatedPGRequest(base, osd.Operation{Code: osd.Read, Length: 127})
	req.MapEpoch = epoch
	reply, err := o.Request(call, req)
	if epoch != 1 && (err != nil || reply.Code != 0 || len(reply.Operations) != 1 || len(data) < 127 || !bytes.Equal(reply.Operations[0].Data, data[:127])) {
		t.Fatal("recent stale read", err)
	}
	wait, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	batch, err := o.NextMap(wait)
	if err != nil {
		t.Fatal("stale read map", epoch, err)
	}
	return batch
}

// Only the prefix through flags for snapshot-free fixture pools. Determined
// from Ceph v20.2.4 src/osd/OSDMap.cc and src/osd/osd_types.cc.
func mapFlagRecords(t *testing.T, blob cephmaps.OSDBlob, source string, incremental bool) map[int64]uint64 {
	t.Helper()
	d := wire.NewDecoder(blob.Data)
	if source == "MON" {
		v, outer := d.Struct(8)
		client, body := outer.Struct(10)
		if v != 8 || incremental && client != 8 || !incremental && client != 9 {
			t.Fatal("MON map and client versions", v, client)
		}
		d = body
	} else if d.U16() != 6 {
		t.Fatal("expected classic OSD map")
	}
	d.Raw(16)
	if d.U32() != blob.Epoch {
		t.Fatal("nested epoch mismatch")
	}
	if incremental {
		d.Raw(8 + 8 + 4) // modified, pool maximum, flags
		d.Bytes()        // embedded full map
		d.Bytes()        // CRUSH
		d.U32()          // max OSD
	} else {
		d.Raw(16) // created, modified
	}
	flags := map[int64]uint64{}
	for range d.Count(14, 1024) {
		id := int64(d.U64())
		version := d.U8()
		if version != 14 || d.U8() != 5 {
			t.Fatal("pool encoding", id, version)
		}
		pool := wire.NewDecoder(d.Bytes())
		pool.Raw(4 + 16 + 4 + 8 + 4) // type through snap_epoch
		snaps, removed := pool.U32(), pool.U32()
		if snaps != 0 || removed != 0 {
			t.Fatal("unexpected pool snapshots")
		}
		pool.U64() // auid
		flags[id] = pool.U64()
		if pool.Err() != nil {
			t.Fatal(pool.Err())
		}
	}
	if d.Err() != nil {
		t.Fatal(d.Err())
	}
	return flags
}
