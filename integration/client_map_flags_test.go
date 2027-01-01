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
// the reduced and full MON offers at the same wire epochs. The stored
// full map comes from osd getmap and pool flags from osd dump. Fresh OSD
// sessions request a recent epoch and an epoch below the trim boundary.
//
//ceph:cluster osd=1 osd_store=bluestore osd_profile=replicated-pg-v8
//scenario:covers CLIENT to MON/MGR
//scenario:covers CLIENT to OSD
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
	options := integrationOptions(t)
	options.EnableFullOSDMapEncoding = true
	reader, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(reader)
	epoch := full.FullMaps[0].Epoch
	stored := adminCommand(t, ctx, c, map[string]any{"prefix": "osd getmap", "epoch": epoch})
	current, err := osd.RequestMaps(ctx, reader, osd.MapRequest{FullFirst: epoch, FullLast: epoch})
	if err != nil || len(current.FullMaps) != 1 || current.FullMaps[0].Epoch != epoch || !bytes.Equal(current.FullMaps[0].Data, stored) {
		t.Fatal("full MON offer did not preserve osd getmap", epoch, err)
	}
	check("MON full offer", current, false)
	changes, err := osd.RequestMaps(ctx, reader, osd.MapRequest{IncrementalFirst: before + 1, IncrementalLast: epoch})
	if err != nil || len(changes.IncrementalMaps) != len(inc.IncrementalMaps) {
		t.Fatal("MON incremental range", err)
	}
	for i, change := range changes.IncrementalMaps {
		if change.Epoch != inc.IncrementalMaps[i].Epoch {
			t.Fatal("different MON incremental epochs")
		}
	}
	check("MON full offer", changes, true)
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
	if source != "OSD" {
		v, outer := d.Struct(8)
		client, body := outer.Struct(10)
		want := uint8(9)
		if testcluster.FixtureRelease(t).Number >= 18 {
			want++ // SERVER_REEF appends primary overrides.
		}
		if incremental {
			want--
		}
		if v != 8 || client != want {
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
		want := uint8(14)
		if source == "MON full offer" {
			want = 29
			switch testcluster.FixtureRelease(t).Number {
			case 20:
				want = 32
			case 21:
				want = 33
			}
		}
		t.Logf("%s incremental=%t epoch=%d pool=%d version=%d", source, incremental, blob.Epoch, id, version)
		if version != want || d.U8() != 5 {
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
