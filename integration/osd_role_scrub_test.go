package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDRoleScrubIntegration schedules a periodic shallow scrub on a
// newly created empty PG. Require a reservation, a terminal map exchange,
// release and a new clean scrub stamp on the stock primary in the same
// acting set. No object checksums, preemption or repair are exercised.
//
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolescrub key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges an extra OSD identity, adds it to the default CRUSH root and upmaps a size-2 pool to it
func TestCephOSDRoleScrubIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || nativeProfile().OSD != "1" {
		t.Skip("requires a disposable OSD fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if !osdRolePeeringAdmitted(t, ctx, controlDir) {
		t.Skip("a pool replicated to an extra Go OSD identity requires an isolated peering scenario")
	}
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)
	before := osdRoleDump(t, ctx, admin)
	fsid := parseUUID(t, before.FSID)
	stockX, ok := before.xinfo(0)
	if stock, up := before.osd(0); !up || stock.Up != 1 || !ok || stockX.Features == 0 {
		t.Fatal("the stock osd.0 is not up with features in the native map")
	}
	var templates osdPeeringResult
	nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "templates"}, &templates)
	pgInfo, err := base64.StdEncoding.DecodeString(templates.Peering.PGInfo)
	if err != nil {
		t.Fatal(err)
	}
	past, err := base64.StdEncoding.DecodeString(templates.Peering.PastIntervals)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := emptyPGInfo(pgInfo, ceph.PGID{}); err != nil {
		t.Fatal(err)
	}

	// Names this test owns.
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	tag := fmt.Sprintf("%x", suffix)
	rule, pool := "ceph-msgr-go-rule-"+tag, "ceph-msgr-scrub-"+tag

	var cleanups []func(context.Context) error
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
			if err := cleanups[i](cleanup); err != nil {
				t.Error("cleanup:", err)
			}
			stop()
		}
	}()
	mon := func(ctx context.Context, command map[string]any) error {
		encoded, err := json.Marshal(command)
		if err != nil {
			return err
		}
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
		if err == nil && result.Code != 0 {
			err = fmt.Errorf("code %d %q", result.Code, result.Message)
		}
		if err != nil {
			return fmt.Errorf("%v: %w", command["prefix"], err)
		}
		return nil
	}

	// The identity.
	uuid := randomUUID(t)
	var created struct {
		ID int `json:"osdid"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd new", "uuid": uuid, "format": "json"}), &created); err != nil || created.ID <= 0 {
		t.Fatal("osd new", err, created)
	}
	id := created.ID
	entity := "osd." + strconv.Itoa(id)
	t.Logf("created %s with UUID %s", entity, uuid)
	cleanups = append(cleanups, func(ctx context.Context) error {
		if dump := osdRoleDump(t, ctx, admin); func() bool { e, ok := dump.osd(id); return ok && e.Up == 1 }() {
			if err := mon(ctx, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}}); err != nil {
				return err
			}
		}
		if err := mon(ctx, map[string]any{"prefix": "osd purge-actual", "id": id, "yes_i_really_mean_it": true}); err != nil {
			return err
		}
		if _, ok := osdRoleDump(t, ctx, admin).osd(id); ok {
			return fmt.Errorf("%s is still in the native map after purge", entity)
		}
		return nil
	})
	var keyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity,
		"caps": []string{"mon", "allow profile osd", "mgr", "allow profile osd", "osd", "allow *"}, "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("OSD credential", err)
	}
	key, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}

	// Listeners on the host address the fixture reaches.
	var localMu sync.Mutex
	var hostAddress netip.Addr
	dial := func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				if !hostAddress.IsValid() {
					hostAddress = tcp.AddrPort().Addr().Unmap()
				}
				localMu.Unlock()
			}
		}
		return conn, err
	}
	probe, err := dial(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach a MON", err)
	}
	_ = probe.Close()
	localMu.Lock()
	address := hostAddress
	localMu.Unlock()
	var nonceBytes [4]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		t.Fatal(err)
	}
	nonce := binary.LittleEndian.Uint32(nonceBytes[:])&0x3fffffff | 1
	bind := func(name string) (net.Listener, ceph.Address) {
		l, err := net.Listen("tcp4", net.JoinHostPort(address.String(), "0"))
		if err != nil {
			t.Fatal(name, err)
		}
		return l, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, uint16(l.Addr().(*net.TCPAddr).Port))}
	}
	publicListener, public := bind("public")
	t.Cleanup(func() { cleanuptest.Close(publicListener) })
	clusterListener, cluster := bind("cluster")
	t.Cleanup(func() { cleanuptest.Close(clusterListener) })
	backListener, back := bind("heartbeat back")
	t.Cleanup(func() { cleanuptest.Close(backListener) })
	frontListener, front := bind("heartbeat front")
	t.Cleanup(func() { cleanuptest.Close(frontListener) })
	t.Logf("Go endpoints: public %v cluster %v back %v front %v", public, cluster, back, front)

	daemon, err := osd.Dial(ctx, osd.Options{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-osd-role", PublicAddresses: []ceph.Address{public},
		ServiceTicketTTL: ttl, DialContext: dial,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(daemon) })
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating OSD secrets", err)
	}
	store := &osdMapStore{changed: make(chan struct{}), fsid: fsid, full: map[uint32][]byte{}, inc: map[uint32][]byte{}}
	drainCtx, stopDrain := context.WithCancel(ctx)
	t.Cleanup(stopDrain)
	go store.drain(drainCtx, daemon)
	monitor, err := daemon.Monitor(ctx)
	if err != nil {
		t.Fatal("MON session", err)
	}
	if err := monitor.Subscribe(ctx, []cephmon.SubscribeItem{{What: "osdmap", Start: 1}}); err != nil {
		t.Fatal(err)
	}
	store.until(t, time.Minute, "the current OSDMap", func() bool { return store.top >= before.Epoch })

	// Heartbeat listeners answer osd.0's pings.
	start := time.Now()
	advertised := map[osd.HeartbeatChannel]ceph.Address{osd.HeartbeatBack: back, osd.HeartbeatFront: front}
	for channel, bound := range map[osd.HeartbeatChannel]net.Listener{osd.HeartbeatBack: backListener, osd.HeartbeatFront: frontListener} {
		l, err := daemon.ListenHeartbeat(osd.HeartbeatListenerOptions{
			Listener: bound, Channel: channel, Addresses: []ceph.Address{advertised[channel]}, ConnectionMode: base.ConnectionMode,
			Authorize: func(_ context.Context, peer osd.HeartbeatIdentity) error {
				if !peer.IdentityBound || peer.Entity != "osd.0" {
					return errors.New("only stock heartbeat peers are expected")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		go (&heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: store.newest, fsid: fsid, upFrom: func() uint32 { return 0 }, start: start}).serve(ctx, l)
	}
	// The public messenger admits nobody: the Go OSD is never primary.
	publicPeers, err := daemon.ListenPeers(osd.PeerListenerOptions{
		Listener: publicListener, Messenger: osd.MessengerPublic, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode,
		Authorize: func(context.Context, osd.PeerIdentity) error { return errors.New("no public peer is expected") },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(publicPeers) })

	clusterPeers, err := daemon.Cluster(osd.ClusterOptions{
		Listener: clusterListener, Addresses: []ceph.Address{cluster}, ConnectionMode: base.ConnectionMode,
		Authorize: func(_ context.Context, peer osd.ClusterIdentity) error {
			if peer.Dialed || peer.Entity != "osd.0" || !peer.IdentityBound || peer.PeerID != 0 {
				return errors.New("only the stock primary is expected")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(clusterPeers) })
	defer cleanuptest.Close(daemon)
	defer cleanuptest.Close(clusterPeers)
	defer stopDrain()
	events := make(chan scrubEvent, 16)
	go serveScrubReplica(drainCtx, clusterPeers, controlDir, int32(id), store, pgInfo, past, events)
	// Boot.
	held := store.newest()
	if err := monitor.SendBoot(ctx, cephosd.OSDBoot{PaxosVersion: uint64(held), Superblock: encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held),
		HBBackAddrs: []ceph.Address{back}, ClusterAddrs: []ceph.Address{cluster}, HBFrontAddrs: []ceph.Address{front},
		Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: stockX.Features}); err != nil {
		t.Fatal("boot", err)
	}
	osdRoleUntil(t, ctx, admin, time.Minute, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 && e.In == 1 })
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add", "id": id, "weight": json.RawMessage("0.0"), "args": []string{"root=default"}})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush remove", "name": entity})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-replicated", "name": rule, "root": "default", "type": "osd"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": rule})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": pool, "pg_num": 1, "pgp_num": 1, "pool_type": "replicated",
		"rule": rule, "size": 2, "autoscale_mode": "off"})
	deleteConfig := osdRoleConfig(t, ctx, admin, "mon", "mon_allow_pool_delete", "true")
	cleanups = append(cleanups, func(context.Context) error { deleteConfig(); return nil })
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd pool rm", "pool": pool, "pool2": pool, "yes_i_really_really_mean_it": true})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application enable", "pool": pool, "app": "rados"})
	lookup := func(pool string) int64 {
		var pools []struct {
			ID   int64  `json:"pool_id"`
			Name string `json:"pool_name"`
		}
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool ls", "detail": "detail", "format": "json"}), &pools); err != nil {
			t.Fatal("osd pool ls", err)
		}
		poolID := int64(-1)
		for _, p := range pools {
			if p.Name == pool {
				poolID = p.ID
			}
		}
		if poolID < 0 {
			t.Fatal("pool", pool, "not listed")
		}
		return poolID
	}
	poolID := lookup(pool)
	pgid := fmt.Sprintf("%d.0", poolID)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap", "pgid": pgid, "id": []int{0, id}})

	primary := int32(0)
	command := func(prefix string) osdCommandReceipt {
		return nativeOSDCommand(t, ctx, osdCommandNativeInput{OSD: &primary, Command: fmt.Sprintf(`{"prefix":%q,"pgid":%q}`, prefix, pgid), Timeout: 5})
	}
	type status struct {
		State  string
		Acting []int
		Info   struct {
			PGID    string
			History struct {
				Clean string `json:"last_clean_scrub_stamp"`
			}
		}
	}
	var last status
	var baseline string
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	phase := 0
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("scrub phase %d, last PG report %+v", phase, last)
		case ev := <-events:
			if ev.err != nil {
				t.Fatal(ev.err)
			}
			t.Logf("scrub phase %d PG %+v epoch %d nonce %d", ev.phase, ev.pg, ev.epoch, ev.nonce)
			if ev.pg != (cephosd.SPGID{PG: ceph.PGID{Pool: uint64(poolID)}, Shard: -1}) || ev.phase != phase+1 || ev.epoch == 0 || baseline == "" {
				t.Fatal("unexpected scrub exchange", ev)
			}
			phase = ev.phase

		case <-ticker.C:
			if phase != 3 && baseline != "" {
				continue
			}
			result := command("query")
			if result.Code != 0 && baseline == "" {
				continue
			}
			last = status{}
			if result.Code != 0 || json.Unmarshal(result.Data, &last) != nil || last.Info.PGID != pgid {
				t.Fatalf("primary PG query %d %.500s", result.Code, result.Data)
			}
			if last.State != "active+clean" || !slices.Equal(last.Acting, []int{0, id}) {
				continue
			}
			stamp := last.Info.History.Clean
			if stamp == "" {
				t.Fatal("missing clean scrub stamp")
			}
			if baseline == "" {
				baseline = stamp
				r := command("schedule-scrub")
				if r.Code != 0 {
					t.Fatalf("schedule-scrub %d %s", r.Code, r.Message)
				}
			} else if stamp > baseline {
				t.Logf("stock primary acting %v %s clean scrub stamp %s -> %s", last.Acting, last.State, baseline, stamp)
				return
			}
		}
	}
}

type scrubEvent struct {
	phase        int
	pg           cephosd.SPGID
	epoch, nonce uint32
	err          error
}

func serveScrubReplica(ctx context.Context, c *osd.Cluster, dir string, id int32, store *osdMapStore, info, past []byte, events chan<- scrubEvent) {
	send := func(ev scrubEvent) {
		select {
		case events <- ev:
		case <-ctx.Done():
		}
	}
	p, err := c.Accept(ctx)
	if err != nil {
		send(scrubEvent{err: err})
		return
	}
	self := ceph.PGShard{OSD: id, Shard: -1}
	for {
		m, err := p.Next(ctx)
		if err != nil {
			send(scrubEvent{err: err})
			return
		}
		var ev scrubEvent
		switch {
		case m.Query != nil:
			q := m.Query
			if q.Query.Type != cephosd.PGQueryInfo {
				send(scrubEvent{err: errors.New("expected info query")})
				return
			}
			var template []byte
			template, err = emptyPGInfo(info, q.PG.PG)
			if err == nil {
				_, err = m.ReplyQueryNotify(ctx, osd.QueryNotifyResponse{EpochSent: max(store.newest(), q.Query.EpochSent), Info: template, PastIntervals: past, PGFeatures: 1})
			}
		case m.Log != nil || m.Info != nil && m.Info.Lease != nil:
			var out cephosd.OSDPGInfo2
			var lease *cephosd.PGLease
			if m.Log != nil {
				out.PG, err = osd.PGLogSPG(*m.Log)
				out.Info, lease, out.EpochSent = m.Log.Info, m.Log.Lease, m.Log.Epoch
			} else {
				out.PG, out.Info, lease, out.EpochSent = m.Info.PG, m.Info.Info, m.Info.Lease, m.Info.EpochSent
			}
			out.EpochSent = max(store.newest(), out.EpochSent)
			out.MinEpoch = out.EpochSent
			if lease != nil {
				out.LeaseAck = &cephosd.PGLeaseAck{ReadableUntilUB: lease.ReadableUntilUB}
			}
			if err == nil {
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{Info: &out})
			}
		case m.Lease != nil:
			_, err = m.AckLease(ctx, max(store.newest(), m.Lease.Epoch), -1, cephosd.PGLeaseAck{ReadableUntilUB: m.Lease.Lease.ReadableUntilUB})
		case m.ScrubReserve != nil:
			v := *m.ScrubReserve
			ev = scrubEvent{phase: 1, pg: v.PG, epoch: v.MapEpoch, nonce: v.Nonce}
			if v.From != (ceph.PGShard{OSD: 0, Shard: -1}) {
				err = errors.New("wrong reserving shard")
			} else if v.Op == cephosd.ScrubRelease {
				ev.phase = 3
			} else if v.Op != cephosd.ScrubRequest {
				err = errors.New("unexpected reservation op")
			} else if _, err = scrubDecision(ctx, dir, "reserve"); err == nil {
				v.Op, v.From = cephosd.ScrubGrant, self
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{ScrubReserve: &v})
			}
		case m.RepScrub != nil:
			v := m.RepScrub
			ev = scrubEvent{phase: 2, pg: v.PG, epoch: v.MinEpoch}
			if !v.Chunky || !v.End.Max || v.Deep || v.MinEpoch > v.MapEpoch {
				err = fmt.Errorf("unexpected empty PG chunk %+v", v)
				break
			}
			var data []byte
			data, err = scrubDecision(ctx, dir, "chunk")
			if err == nil {
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{RepScrubMap: &cephosd.OSDRepScrubMap{PG: v.PG, MapEpoch: v.MinEpoch, From: self, Map: data}})
			}
		}
		if err != nil {
			send(scrubEvent{err: err})
			return
		}
		if ev.phase != 0 {
			send(ev)
		}
	}
}

func scrubDecision(ctx context.Context, dir, action string) ([]byte, error) {
	if err := testcluster.RequestControl(ctx, dir, "osd-scrub", "osd-scrub-completed", action); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(dir, "osd-scrub-decision.json"))
	if err != nil {
		return nil, err
	}
	var r struct {
		Grant bool
		Map   []byte
	}
	if json.Unmarshal(b, &r) != nil || r.Grant != (action == "reserve") || (len(r.Map) > 0) != (action == "chunk") {
		return nil, errors.New("unexpected fixture scrub decision")
	}
	return r.Map, nil
}
