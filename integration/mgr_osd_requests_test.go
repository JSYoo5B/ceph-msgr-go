package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephMgrOSDRequestsIntegration disables periodic scrubs and observes
// the requested scrubs through successive PG stamps. A second pool has
// two replicas but one OSD. Its PG can be in the Clean state machine
// while reporting degraded. Clean discards SetForceRecovery, so check
// delivery at the PG in the OSD log, without asserting recovery starts.
// See Ceph v20.2.4 src/osd/PeeringState.h and PeeringState.cc.
//
//scenario:row mgr-messages.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrosdrequests key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:covers Daemon-to-daemon
//fixture:isolated replaces the active manager and changes scrub flags on a disposable cluster
func TestCephMgrOSDRequestsIntegration(t *testing.T) {
	dir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if _, ok := mgrDaemonDump(t, ctx, dir, "requests-admission"); !ok {
		t.Skip("requires mgr-daemon-control")
	}
	var base osdFixtureOracle
	if raw, err := os.ReadFile(filepath.Join(dir, "osd-oracle.json")); err != nil || json.Unmarshal(raw, &base) != nil {
		t.Fatal("OSD oracle", err)
	}
	pools := createOwnedPools(t, ctx, base, 1)
	degraded := nativePool(t, ctx, "create", map[string]any{"slot": 2, "size": 2, "min_size": 1, "pg_num": 1, "hashpspool": isReplicatedPGFixtureProfile()})
	if degraded.PoolID <= 0 || degraded.PoolID == pools.ids[1] || degraded.PoolID == base.Pool {
		t.Fatal("unexpected degraded pool")
	}
	poolSeed(t, ctx, 2, "recovery", "", []byte("degraded"), nil)
	run := activeTestManager(t, ctx, dir, nil, func(_ context.Context, id presence.PeerIdentity) error {
		if id.Entity == "osd.0" {
			return nil
		}
		return presence.ErrPeerDenied
	})
	adminCommand(t, ctx, run.admin, map[string]any{"prefix": "config set", "who": "osd.0", "name": "debug_osd", "value": "10/10"})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		adminCommand(t, cleanup, run.admin, map[string]any{"prefix": "config rm", "who": "osd.0", "name": "debug_osd"})
	})
	for _, flag := range []string{"noscrub", "nodeep-scrub"} {
		adminCommand(t, ctx, run.admin, map[string]any{"prefix": "osd set", "key": flag})
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			adminCommand(t, cleanup, run.admin, map[string]any{"prefix": "osd unset", "key": flag})
		})
	}
	var current struct {
		Epoch uint32 `json:"epoch"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, run.admin, map[string]any{"prefix": "osd dump", "format": "json"}), &current); err != nil || current.Epoch == 0 {
		t.Fatal("map epoch", err)
	}
	p, err := run.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	open, err := p.Next(ctx)
	if err != nil || open.Open == nil || open.Open.DaemonName != "0" {
		t.Fatal("OSD open", err)
	}
	if err := p.Configure(ctx, cephmgr.MgrConfigureData{StatsPeriod: 1}); err != nil {
		t.Fatal(err)
	}
	wait := func(pg ceph.PGID, condition func(cephmgr.PGStat) bool) cephmgr.PGStat {
		t.Helper()
		deadline, stop := context.WithTimeout(ctx, 100*time.Second)
		defer stop()
		var last cephmgr.PGStat
		for {
			m, err := p.Next(deadline)
			if err != nil {
				t.Fatalf("PG %v last state %#x scrub %v deep %v: %v", pg, last.State, last.LastScrubStamp, last.LastDeepScrubStamp, err)
			}
			if m.PGStats == nil || m.PGStats.Epoch < current.Epoch || m.PGStats.FSID != run.daemon.Identity().FSID {
				continue
			}
			for _, e := range m.PGStats.PGs {
				if e.PG == pg {
					last = e.Stat
					if condition(last) {
						t.Logf("PG %v epoch %d state %#x scrub %v deep %v", pg, m.PGStats.Epoch, last.State, last.LastScrubStamp, last.LastDeepScrubStamp)
						return last
					}
				}
			}
		}
	}
	after := func(a, b ceph.UTime) bool {
		return a.Seconds > b.Seconds || a.Seconds == b.Seconds && a.Nanoseconds > b.Nanoseconds
	}
	// Ceph v20.2.4 src/osd/osd_types.h PG_STATE bits.
	const (
		activeClean = 2 | 4
		degradedBit = 1 << 10
		forced      = 1 << 30
	)
	pg := ceph.PGID{Pool: uint64(pools.ids[1])}
	before := wait(pg, func(s cephmgr.PGStat) bool { return s.State&activeClean == activeClean })
	for _, deep := range []bool{false, true} {
		if err := p.Scrub(ctx, cephosd.OSDScrub2{FSID: run.daemon.Identity().FSID, Epoch: current.Epoch, PGs: []cephosd.SPGID{{PG: pg, Shard: -1}}, Deep: deep}); err != nil {
			t.Fatal(err)
		}
		before = wait(pg, func(s cephmgr.PGStat) bool {
			if deep {
				return after(s.LastDeepScrubStamp, before.LastDeepScrubStamp)
			}
			return after(s.LastScrubStamp, before.LastScrubStamp)
		})
	}
	pg = ceph.PGID{Pool: uint64(degraded.PoolID)}
	wait(pg, func(s cephmgr.PGStat) bool {
		return s.State&degradedBit != 0 && s.State&forced == 0 && s.Sum.NumObjects > 0
	})
	events := func() []string {
		t.Helper()
		call, stop := context.WithTimeout(ctx, 35*time.Second)
		defer stop()
		if err := testcluster.RequestControl(call, dir, "mgr-force-log", "mgr-force-log-completed", strconv.FormatUint(pg.Pool, 10)); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "mgr-force-log.json"))
		var got []string
		if err != nil || json.Unmarshal(raw, &got) != nil {
			t.Fatal("force log", err)
		}
		return got
	}
	if got := events(); len(got) != 0 {
		t.Fatal("preexisting force events", got)
	}
	want := []string{"SetForceRecovery", "UnsetForceRecovery"}
	for i, opt := range []uint8{1, 5} {
		if err := p.ForceRecovery(ctx, cephosd.OSDForceRecovery{FSID: run.daemon.Identity().FSID, PGs: []cephosd.SPGID{{PG: pg, Shard: -1}}, Options: opt}); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(30 * time.Second)
		for {
			got := events()
			if slices.Equal(got, want[:i+1]) {
				t.Logf("osd.0 PG %d.0 processed %v", pg.Pool, got)
				break
			}
			if !time.Now().Before(deadline) || !slices.Equal(got, want[:i]) {
				t.Fatalf("PG %d.0 events %v, want %v", pg.Pool, got, want[:i+1])
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
}
