package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestCephMgrStandbySessionIntegration registers two scoped standbys.
// A native config show must read back the option sent in the open before
// and after stock failover. The first session carries two report periods.
// The standby missing hostname must lose each connection even if configure
// arrives first. See Ceph v20.2.4 src/mgr/DaemonServer.cc, src/mgr/Mgr.cc
// and src/mon/MgrMonitor.cc.
//
//spec:live MGR daemon messages
//scenario:row mgr-daemon.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrstandbysession key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated registers two temporary standbys and fails the active MGR without restoring its role
func TestCephMgrStandbySessionIntegration(t *testing.T) {
	dir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	initial, ok := mgrDaemonDump(t, ctx, dir, "initial")
	if !ok {
		t.Skip("requires mgr-daemon-control")
	}
	if !initial.Available || len(initial.Standbys) == 0 {
		t.Fatal("need stock active and standby")
	}
	admin, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(admin) })
	ttl := runningServiceTicketTTL(t, ctx, admin)
	seed := standbyMonitor(t, ctx, admin, initial.Standbys[0].GID)
	good := registerStandby(t, ctx, admin, seed, ttl, map[string]string{"hostname": "standby-probe"})
	bad := registerStandby(t, ctx, admin, seed, ttl, map[string]string{"probe": "no-host"})
	registered := func(d nativeMgrDump) bool {
		return d.Available && d.standby(good.Identity().GlobalID, good.Identity().Name) && d.standby(bad.Identity().GlobalID, bad.Identity().Name)
	}
	active := waitMgrDump(t, ctx, dir, "registered", registered)
	s := observeStandbyOpen(t, ctx, admin, good, active, "17", 2)
	defer cleanuptest.Close(s)
	for i := 0; i < 3; i++ {
		refused := dialStandby(t, ctx, bad, active)
		if err := refused.SendOpen(ctx, presence.ManagerOpen{}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-refused.Done():
			t.Logf("standby without hostname attempt %d ended: %v", i+1, refused.Err())
		case <-time.After(10 * time.Second):
			t.Fatal("standby without hostname stayed connected")
		}
		cleanuptest.Close(refused)
	}
	before, _ := mgrDaemonDump(t, ctx, dir, "before-fail")
	if !registered(before) || before.ActiveGID != active.ActiveGID {
		t.Fatal("unexpected manager change")
	}
	lowest := before.Standbys[0]
	for _, v := range before.Standbys {
		if v.GID < lowest.GID {
			lowest = v
		}
	}
	t.Logf("promotion order check: stock %d, Go %d and %d, lowest %d", initial.Standbys[0].GID, good.Identity().GlobalID, bad.Identity().GlobalID, lowest.GID)
	if !initial.standby(lowest.GID, lowest.Name) {
		t.Fatal("stock standby is not first for promotion")
	}
	if err := s.Err(); err != nil {
		t.Fatal("standby session ended before failover", err)
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": active.ActiveName})
	select {
	case <-s.Done():
		t.Log("old session ended", s.Err())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	promoted := waitMgrDump(t, ctx, dir, "promoted", func(d nativeMgrDump) bool { return registered(d) && d.ActiveGID == lowest.GID })
	replacement := observeStandbyOpen(t, ctx, admin, good, promoted, "23", 0)
	cleanuptest.Close(replacement)
}

// Each MON advances its own sequence of global IDs. With this fixture's
// stable MonMap, the remainder identifies the issuing rank. Use the stock
// standby's allocator so the Go standbys receive higher IDs even when a
// different MON is far behind. See Ceph v20.2.4 src/mon/AuthMonitor.cc.
func standbyMonitor(t *testing.T, ctx context.Context, admin *control.Client, gid uint64) string {
	t.Helper()
	var monMap struct{ Mons []nativeMonEntry }
	data := adminCommand(t, ctx, admin, map[string]any{"prefix": "mon dump", "format": "json"})
	if err := json.Unmarshal(data, &monMap); err != nil || len(monMap.Mons) == 0 {
		t.Fatal("standby MonMap", err)
	}
	rank := gid % uint64(len(monMap.Mons))
	for _, member := range monMap.Mons {
		if member.Rank == rank {
			return msgr2Address(t, member.Addrs.Addrvec).Endpoint.String()
		}
	}
	t.Fatalf("no MON rank %d for stock standby %d", rank, gid)
	return ""
}

func registerStandby(t *testing.T, ctx context.Context, admin *control.Client, seed string, ttl time.Duration, metadata map[string]string) *mgr.Daemon {
	t.Helper()
	name := fmt.Sprintf("gostandby%d", time.Now().UnixNano())
	entity := "mgr." + name
	var created []struct{ Key string }
	data := adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile mgr", "osd", "allow *", "mds", "allow *"}, "format": "json"})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		defer adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "mgr fail", "who": name})
	})
	if json.Unmarshal(data, &created) != nil || len(created) != 1 {
		t.Fatal("scoped MGR credential")
	}
	key, err := ceph.ParseKey(created[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	base := integrationOptions(t)
	base.Monitors = []string{seed}
	// The MON that issued the credential may be ahead of the allocator.
	// Wait for readback there before the first standby authentication.
	allocator, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(allocator)
	raw, err := json.Marshal(map[string]string{"prefix": "auth get", "entity": entity, "format": "json"})
	if err != nil {
		t.Fatal(err)
	}
	for {
		result, err := allocator.MonCommand(ctx, ceph.Command{JSON: raw})
		if result.Code != -2 {
			var found []struct{ Key string }
			if err != nil || json.Unmarshal(result.Data, &found) != nil || len(found) != 1 || found[0].Key != created[0].Key {
				t.Fatal("standby credential readback", result.Code, err)
			}
			break
		}
		t.Log("standby credential not yet visible at allocating MON")
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	d, err := mgr.Dial(ctx, mgr.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, DialContext: base.DialContext})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(d) })
	loop := startBeaconLoop(d, mgr.Beacon{Metadata: metadata})
	t.Cleanup(func() {
		if err := loop.close(); err != nil {
			t.Error(err)
		}
	})
	return d
}

func dialStandby(t *testing.T, ctx context.Context, d *mgr.Daemon, active nativeMgrDump) mgr.ManagerSession {
	t.Helper()
	s, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: active.ActiveGID, Addresses: []ceph.Address{msgr2Address(t, active.ActiveAddrs.Addrvec)}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func observeStandbyOpen(t *testing.T, ctx context.Context, admin *control.Client, d *mgr.Daemon, active nativeMgrDump, value string, periods int) mgr.ManagerSession {
	t.Helper()
	// The CLI can see a promotion before the admin session receives it.
	// Bind the config observation to the same active as the standby dial.
	observed, err := admin.WaitMgrMap(ctx, active.Epoch-1)
	if err != nil || !observed.Available || observed.GlobalID != active.ActiveGID {
		t.Fatalf("admin MgrMap epoch %d active %d, want available %d at epoch >= %d: %v", observed.MapEpoch, observed.GlobalID, active.ActiveGID, active.Epoch, err)
	}
	// DaemonState.h stores option -> level -> value and ignored MON values.
	var config wire.Encoder
	config.U32(1)
	config.String("debug_mgr")
	config.U32(1)
	config.U32(5)
	config.String(value)
	config.U32(0)
	raw, err := json.Marshal(map[string]string{"prefix": "config show", "who": d.Identity().Entity, "key": "debug_mgr"})
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 20; attempt++ {
		s := dialStandby(t, ctx, d, active)
		if err := s.SendOpen(ctx, presence.ManagerOpen{Config: config.Data}); err != nil {
			t.Fatal(err)
		}
		m, err := s.Next(ctx)
		if err == nil && (m.Configure == nil || m.Configure.StatsPeriod <= 0) {
			t.Fatal("configure", m)
		}
		if err == nil {
			res, queryErr := admin.MgrCommand(ctx, ceph.Command{JSON: raw})
			if queryErr == nil && strings.TrimSpace(string(res.Data)) == value {
				t.Logf("active %s read standby debug_mgr=%s, period %s", active.ActiveName, value, m.Configure.StatsPeriod)
				var packed wire.Encoder
				packed.Struct(1, 1, nil)
				for i := 0; i < periods; i++ {
					select {
					case <-time.After(m.Configure.StatsPeriod):
					case <-s.Done():
						t.Fatal("session ended before report", s.Err())
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					if err := s.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: d.Identity().Name, Packed: packed.Data}); err != nil {
						t.Fatal(err)
					}
				}
				return s
			}
			t.Log("config show", res.Code, queryErr)
		}
		select {
		case <-s.Done():
			t.Log("metadata not loaded", s.Err())
		case <-time.After(5 * time.Second):
			t.Fatal("open not confirmed on live session", err)
		}
		cleanuptest.Close(s)
		time.Sleep(time.Second)
	}
	t.Fatal("stock MGR never accepted standby open")
	return nil
}
