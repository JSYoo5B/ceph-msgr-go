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
	"slices"
	"strconv"
	"strings"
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
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestCephOSDRoleRecoveryIntegration writes through librados while the
// Go replica is down with noout. Withhold the first reply, change min_size
// and require the primary to restart in a new interval. Break the transport
// on the restarted push. Check every byte and cursor before replying, then
// require a clean stock PG. The replica keeps data only in memory.
//
//spec:live OSD daemon recovery and backfill
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolerecovery key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges an extra OSD identity, adds it to the default CRUSH root and upmaps a size-2 pool to it
func TestCephOSDRoleRecoveryIntegration(t *testing.T) {
	runRecovery(t, false)
}

// TestCephOSDRoleBackfillIntegration trims the native log before adding
// the replica, refuses its first reservation, and reports a surplus object
// in the replica digest. Require removal, data and finish acknowledgement.
//
//spec:live OSD daemon recovery and backfill
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolebackfill key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges an extra OSD identity, adds it to the default CRUSH root and upmaps a size-2 pool to it
func TestCephOSDRoleBackfillIntegration(t *testing.T) { runRecovery(t, true) }

func runRecovery(t *testing.T, backfill bool) {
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
	rule, pool := "ceph-msgr-go-rule-"+tag, "ceph-msgr-recovery-"+tag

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
		Listener: publicListener, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode,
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
	events := make(chan recoveryEvent, 32)
	payload := strings.Repeat(tag, 129)[:1026]
	go serveRecoveryReplica(drainCtx, clusterPeers, int32(id), pgInfo, past, payload, backfill, events)
	boot := func() {
		held := store.newest()
		if err := monitor.SendBoot(ctx, cephosd.OSDBoot{PaxosVersion: uint64(held), Superblock: encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held),
			HBBackAddrs: []ceph.Address{back}, ClusterAddrs: []ceph.Address{cluster}, HBFrontAddrs: []ceph.Address{front},
			Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: stockX.Features}); err != nil {
			t.Fatal("boot", err)
		}
		osdRoleUntil(t, ctx, admin, time.Minute, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 && e.In == 1 })
	}
	boot()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add", "id": id, "weight": json.RawMessage("0.0"), "args": []string{"root=default"}})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush remove", "name": entity})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-replicated", "name": rule, "root": "default", "type": "osd"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": rule})
	})
	if backfill {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd out", "ids": []string{strconv.Itoa(id)}})
	} else {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd set", "key": "noout"})
		cleanups = append(cleanups, func(ctx context.Context) error {
			return mon(ctx, map[string]any{"prefix": "osd unset", "key": "noout"})
		})
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}})
		down := osdRoleUntil(t, ctx, admin, time.Minute, "down and in", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 0 && e.In == 1 })
		store.until(t, time.Minute, "down map", func() bool { return store.top >= down.Epoch })
	}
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
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool set", "pool": pool, "var": "min_size", "val": "1"})
	undoChunk := osdRoleConfig(t, ctx, admin, "osd.0", "osd_recovery_max_chunk", "512")
	defer undoChunk()
	if backfill {
		for _, option := range []string{"osd_min_pg_log_entries", "osd_max_pg_log_entries", "osd_pg_log_trim_min"} {
			undo := osdRoleConfig(t, ctx, admin, "osd.0", option, "1")
			defer undo()
		}
		undo := osdRoleConfig(t, ctx, admin, "osd.0", "osd_backfill_retry_interval", "5")
		defer undo()
	}
	primary := int32(0)
	command := func(prefix string) osdCommandReceipt {
		return nativeOSDCommand(t, ctx, osdCommandNativeInput{OSD: &primary, Command: fmt.Sprintf(`{"prefix":%q,"pgid":%q}`, prefix, pgid), Timeout: 5})
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var last string
	var chunks, scans int
	var interrupted bool
	var complete, denied, removed, finished, reserved, advanced bool
	wait := func(added bool) {
		t.Helper()
		for {
			select {
			case <-ctx.Done():
				t.Fatalf("PG %s chunks %d scans %d: %v", last, chunks, scans, ctx.Err())
			case ev := <-events:
				if ev.err != nil {
					t.Fatal(ev.err)
				}
				t.Logf("recovery event %+v", ev)
				if ev.interrupt {
					interrupted = true
					adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool set", "pool": pool, "var": "min_size", "val": "2"})
				}
				advanced = advanced || ev.advanced
				removed = removed || ev.removed
				finished = finished || ev.finished
				reserved = reserved || ev.reserved
				if ev.chunk {
					chunks++
					complete = ev.complete
				}
				if ev.scan {
					scans++
				}
				continue
			case <-ticker.C:
			}
			r := command("query")
			var status struct {
				State  string
				Acting []int
			}
			if r.Code != 0 || json.Unmarshal(r.Data, &status) != nil {
				continue
			}
			if last != status.State {
				t.Logf("PG %s %v", status.State, status.Acting)
			}
			last = status.State
			denied = denied || strings.Contains(last, "backfill_toofull")
			if !added && strings.HasPrefix(last, "active+") && slices.Equal(status.Acting, []int{0}) {
				return
			}
			if added && complete && last == "active+clean" && slices.Equal(status.Acting, []int{0, id}) {
				return
			}
		}
	}
	wait(false)
	data := []string{payload}
	if backfill {
		data = []string{"1", "2", "3", "4", "5", "6", "7", payload}
	}
	var result osdPeeringResult
	nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "io", "pool": pool, "object": "partial", "data": data}, &result)
	io := result.Peering
	for _, write := range io.Writes {
		if write.Code != 0 {
			t.Fatalf("native write %+v", write)
		}
	}
	if len(io.Writes) != len(data) || io.ReadCode != len(payload) || io.Read != payload {
		t.Fatalf("native write/read: %+v", io)
	}
	if backfill {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd in", "ids": []string{strconv.Itoa(id)}})
	} else {
		boot()
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap", "pgid": pgid, "id": []int{0, id}})
	wait(true)
	if !reserved || !backfill && !interrupted || backfill && (scans == 0 || !removed || !advanced || !finished || !denied) {
		t.Fatalf("reservation %t scans %d remove %t finish %t denied %t", reserved, scans, removed, finished, denied)
	}
	if chunks < 2 {
		t.Fatal("expected partial transfer", chunks)
	}
	t.Logf("native read %d bytes, %d chunks and %d scans, %s", io.ReadCode, chunks, scans, last)
}

type recoveryEvent struct {
	interrupt                             bool
	removed, finished, reserved, advanced bool
	kind                                  uint16
	chunk, scan, complete                 bool
	err                                   error
}

// The map subscription can advance before the replica processes a queued
// request. Keep the reply in the request's interval so the primary can
// discard a late event. A lease has only one epoch. Preserve a
// separate minimum or query epoch when present, even if it is older.
func recoveryReplyEpochs(m *osd.ClusterMessage) (sent, requested uint32) {
	switch {
	case m.Log != nil && m.Log.QueryEpoch != 0:
		return m.Log.Epoch, m.Log.QueryEpoch
	case m.Info != nil && m.Info.MinEpoch != 0:
		return m.Info.EpochSent, m.Info.MinEpoch
	case m.Scan != nil:
		return m.Scan.MapEpoch, m.Scan.QueryEpoch
	case m.Backfill != nil:
		return m.Backfill.MapEpoch, m.Backfill.QueryEpoch
	default:
		epoch := replicaMessageEpoch(m)
		return epoch, epoch
	}
}

func TestRecoveryReplicaInterval(t *testing.T) {
	// Deliver requests from both sides of a map change after map 28 arrived.
	for _, epoch := range []uint32{27, 28} {
		for _, m := range []*osd.ClusterMessage{
			{Lease: &cephosd.OSDPGLease{Epoch: epoch}},
			{Query: &cephosd.OSDPGQuery2{Query: cephosd.PGQuery{EpochSent: epoch}}},
			{Log: &cephosd.OSDPGLog{Epoch: epoch}},
			{Info: &cephosd.OSDPGInfo2{EpochSent: epoch, Lease: &cephosd.PGLease{}}},
		} {
			if sent, requested := recoveryReplyEpochs(m); sent != epoch || requested != epoch {
				t.Fatalf("request at %d answered at %d/%d", epoch, sent, requested)
			}
		}
		for _, m := range []*osd.ClusterMessage{
			{Log: &cephosd.OSDPGLog{Epoch: epoch, QueryEpoch: 26}},
			{Info: &cephosd.OSDPGInfo2{EpochSent: epoch, MinEpoch: 26, Lease: &cephosd.PGLease{}}},
			{Scan: &cephosd.OSDPGScan{Op: 1, MapEpoch: epoch, QueryEpoch: 26}},
			{Backfill: &cephosd.OSDPGBackfill{Op: 3, MapEpoch: epoch, QueryEpoch: 26}},
		} {
			if sent, requested := recoveryReplyEpochs(m); sent != epoch || requested != 26 {
				t.Fatalf("request at %d/26 answered at %d/%d", epoch, sent, requested)
			}
		}
	}
}

func serveRecoveryReplica(ctx context.Context, c *osd.Cluster, id int32, info, past []byte, payload string, backfill bool, events chan<- recoveryEvent) {
	send := func(ev recoveryEvent) {
		select {
		case events <- ev:
		case <-ctx.Done():
		}
	}
	p, err := c.Accept(ctx)
	if err != nil {
		send(recoveryEvent{err: err})
		return
	}
	var progress cephosd.RecoveryProgress
	var version ceph.EVersion
	var generation uint64
	var interruptedAt uint32
	var received []byte
	var rejected, finished bool
	var activated []byte
	self := ceph.PGShard{OSD: id, Shard: -1}
	for {
		m, err := p.Next(ctx)
		if err != nil {
			send(recoveryEvent{err: err})
			return
		}
		var ev recoveryEvent
		sent, requested := recoveryReplyEpochs(m)
		switch {
		case m.Query != nil:
			q := m.Query
			if q.Query.Type != cephosd.PGQueryInfo {
				send(recoveryEvent{err: errors.New("expected info query")})
				return
			}
			var template []byte
			template, err = emptyPGInfo(info, q.PG.PG)
			if finished {
				// The stock primary re-peers after dropping the temporary acting set.
				// Preserve its activation history and report the completed backfill.
				template = slices.Clone(activated)
				i := len(template) - 53
				if i < 59 || template[0] != 34 || template[i+1] != 4 || template[i+2] != 3 || binary.LittleEndian.Uint32(template[i+3:]) != 33 || template[i+40] != 1 || binary.LittleEndian.Uint32(template[i+45:]) != 0 {
					err = errors.New("unexpected activation PG info")
					break
				}
				copy(template[35:47], template[23:35])
				template[i+27] = 1
			}
			if err == nil {
				_, err = m.ReplyQueryNotify(ctx, osd.QueryNotifyResponse{EpochSent: sent, Info: template, PastIntervals: past, PGFeatures: 1})
			}
		case m.Log != nil || m.Info != nil && m.Info.Lease != nil:
			var out cephosd.OSDPGInfo2
			var lease *cephosd.PGLease
			if m.Log != nil {
				out.PG, err = osd.PGLogSPG(*m.Log)
				out.Info, lease = m.Log.Info, m.Log.Lease
			} else {
				out.PG, out.Info, lease = m.Info.PG, m.Info.Info, m.Info.Lease
			}
			activated = out.Info
			out.EpochSent, out.MinEpoch = sent, requested
			if lease != nil {
				out.LeaseAck = &cephosd.PGLeaseAck{ReadableUntilUB: lease.ReadableUntilUB}
			}
			if err == nil {
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{Info: &out})
			}
		case m.Lease != nil:
			_, err = m.AckLease(ctx, sent, -1, cephosd.PGLeaseAck{ReadableUntilUB: m.Lease.Lease.ReadableUntilUB})
		case m.RecoveryReserve != nil:
			slot := *m.RecoveryReserve
			ev.reserved = !backfill && slot.Op == 0
			if slot.Op == 0 {
				slot.Op = 1
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{RecoveryReserve: &slot})
			}
		case m.BackfillReserve != nil:
			slot := *m.BackfillReserve
			ev.reserved = backfill && slot.Op == 0
			if slot.Op == 0 {
				slot.Op = 1
				if !rejected {
					slot.Op = 2
					rejected = true
				}
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{BackfillReserve: &slot})
			}
		case m.Scan != nil:
			q := *m.Scan
			if q.Op != 1 || len(received) != 0 {
				err = errors.New("unexpected scan")
				break
			}
			q.Op = 2
			q.From = self
			q.MapEpoch, q.QueryEpoch = sent, requested
			q.End = cephosd.HObject{Max: true, Pool: -1 << 63}
			q.Digest = surplusDigest(q.PG.PG.Pool)
			_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{Scan: &q})
			ev.scan = true
		case m.Push != nil:
			v := m.Push
			if len(v.Pushes) != 1 || v.From != (ceph.PGShard{OSD: 0, Shard: -1}) || v.MinEpoch > v.MapEpoch {
				err = errors.New("invalid push batch")
				break
			}
			part := v.Pushes[0]
			if generation == 0 {
				generation = m.Generation
				version = part.Version
				progress.First = true
			}
			if m.Generation != generation || part.Version != version || version.Version == 0 || part.Object.Name != "partial" || part.Before != progress || len(part.Included) != 1 || part.Included[0].Offset != uint64(len(received)) {
				err = fmt.Errorf("unexpected push identity %+v before %+v expected %+v extents %+v", part.Object, part.Before, progress, part.Included)
				break
			}
			if !backfill && interruptedAt == 0 {
				if part.After.DataComplete || v.MinEpoch == 0 {
					err = errors.New("expected partial push in first interval")
					break
				}
				interruptedAt = v.MinEpoch
				ev.interrupt = true
				break
			}
			if !backfill && v.MinEpoch <= interruptedAt {
				err = fmt.Errorf("recovery restarted at %d after %d", v.MinEpoch, interruptedAt)
				break
			}
			received = append(received, part.Data...)
			progress = part.After
			if !strings.HasPrefix(payload, string(received)) || progress.DataTo != uint64(len(received)) || progress.DataComplete != (len(received) == len(payload)) {
				err = fmt.Errorf("bad payload length %d progress %+v", len(received), progress)
				break
			}
			if part.Before.First {
				p.Break()
			}
			batch := v.RecoveryBatch
			batch.From = self
			_, err = p.Send(ctx, generation, osd.ClusterOutbound{PushReply: &cephosd.OSDPGPushReply{RecoveryBatch: batch, Objects: []cephosd.HObject{part.Object}}})
			ev.chunk = true
			ev.complete = progress.DataComplete && progress.OmapComplete
		case m.BackfillRemove != nil:
			r := m.BackfillRemove
			if len(r.Objects) != 1 || r.Objects[0].Object.Name != "surplus" || r.Objects[0].Version != (ceph.EVersion{Epoch: 1, Version: 1}) {
				err = errors.New("unexpected backfill removal")
			}
			ev.removed = true
		case m.Backfill != nil:
			ack := *m.Backfill
			ev.advanced = ack.Op == 2
			if ack.Op == 3 {
				ack.Op = 4
				ev.finished = true
				finished = true
				ack.MapEpoch, ack.QueryEpoch = sent, requested
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{Backfill: &ack})
			}
		default:
			ev.kind = m.Type
		}
		if err != nil {
			send(recoveryEvent{err: err})
			return
		}
		if m.Lease == nil && m.Info == nil {
			ev.kind = m.Type
			send(ev)
		}
	}
}

// surplusDigest describes a single fixture-only HEAD at the start of
// the only PG. The primary must ask the replica to remove it.
func surplusDigest(pool uint64) []byte {
	var obj, d wire.Encoder
	obj.String("")
	obj.String("surplus")
	obj.U64(^uint64(1))
	obj.U32(0)
	obj.U8(0)
	obj.String("")
	obj.U64(pool)
	d.U32(1)
	d.Struct(4, 3, obj.Data)
	d.U64(1)
	d.U32(1)
	return d.Data
}
