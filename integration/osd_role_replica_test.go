package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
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

type replicaScenario int

const (
	replicaScrub replicaScenario = iota
	replicaRecovery
	replicaBackfill
	replicaNetwork
)

// runReplicaScenario starts the scenario's responder before boot and keeps
// the monitor and cleanup stack alive until the primary finishes its work.
func runReplicaScenario(t *testing.T, scenario replicaScenario) {
	t.Helper()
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
	if !roleAdmission(t, ctx, controlDir, "osd-role-peering") {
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
	purpose := "recovery"
	switch scenario {
	case replicaScrub:
		purpose = "scrub"
	case replicaNetwork:
		purpose = "network"
	}
	rule, pool := "ceph-msgr-go-rule-"+tag, "ceph-msgr-"+purpose+"-"+tag

	setup := rolePoolSetup{t: t, admin: admin}
	defer setup.cleanup()
	id, entity, uuid, key := setup.createIdentity(ctx, base)

	address, nonce := roleHost(t, ctx, base)
	var split *osdSplitNetwork
	if scenario == replicaNetwork {
		split = newOSDSplitNetwork(t, before, address)
	}
	clusterAddress := address
	if split != nil {
		clusterAddress = split.cluster.Addr()
	}
	publicListener, public := bindRoleListener(t, "public", address, nonce)
	t.Cleanup(func() { cleanuptest.Close(publicListener) })
	clusterListener, cluster := bindRoleListener(t, "cluster", clusterAddress, nonce)
	t.Cleanup(func() { cleanuptest.Close(clusterListener) })
	backListener, back := bindRoleListener(t, "heartbeat back", clusterAddress, nonce)
	t.Cleanup(func() { cleanuptest.Close(backListener) })
	frontListener, front := bindRoleListener(t, "heartbeat front", address, nonce)
	t.Cleanup(func() { cleanuptest.Close(frontListener) })
	t.Logf("Go endpoints: public %v cluster %v back %v front %v", public, cluster, back, front)

	daemon, err := osd.Dial(ctx, osd.Options{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-osd-role", PublicAddresses: []ceph.Address{public},
		ServiceTicketTTL: ttl, DialContext: base.DialContext,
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

	serveHeartbeats := func() {
		t.Helper()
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
			server := &heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: store.newest, fsid: fsid, upFrom: func() uint32 { return 0 }, start: start}
			if split != nil {
				split.servers[channel] = server
			}
			go server.serve(ctx, l)
		}

	}
	serveHeartbeats()
	// Only the network scenario directs a client command to the replica.
	publicPeers, err := daemon.ListenPeers(osd.PeerListenerOptions{
		Listener: publicListener, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode,
		Authorize: func(_ context.Context, peer osd.PeerIdentity) error {
			if split != nil && peer.IdentityBound && peer.Entity == "client.admin" && peer.Target == public && peer.Local == public.Endpoint && split.public.Contains(peer.Remote.Addr()) {
				return nil
			}
			return errors.New("unexpected public peer")
		},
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
			if split != nil && (peer.Remote.Addr() != split.primary.Endpoint.Addr() || !slices.Contains(peer.Addresses, split.primary)) {
				return errors.New("wrong primary cluster endpoint")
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
	var scrubEvents chan scrubEvent
	var recoveryEvents chan recoveryEvent
	var payload string
	backfill := scenario == replicaBackfill
	startResponder := func() {
		t.Helper()
		if scenario == replicaScrub {
			scrubEvents = make(chan scrubEvent, 16)
			go serveScrubReplica(drainCtx, clusterPeers, controlDir, int32(id), store, pgInfo, past, scrubEvents)
		} else if split == nil {
			recoveryEvents = make(chan recoveryEvent, 32)
			payload = strings.Repeat(tag, 129)[:1026]
			go serveRecoveryReplica(drainCtx, clusterPeers, int32(id), pgInfo, past, payload, backfill, recoveryEvents)
		}

	}
	startResponder()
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
	setup.installRule(ctx, id, entity, rule, "default", json.RawMessage("0.0"))
	prepareRecoveryInterval := func() {
		t.Helper()
		switch scenario {
		case replicaBackfill:
			adminCommand(t, ctx, admin, map[string]any{"prefix": "osd out", "ids": []string{strconv.Itoa(id)}})
		case replicaRecovery:
			adminCommand(t, ctx, admin, map[string]any{"prefix": "osd set", "key": "noout"})
			setup.cleanups = append(setup.cleanups, func(ctx context.Context) error {
				return setup.mon(ctx, map[string]any{"prefix": "osd unset", "key": "noout"})
			})
			adminCommand(t, ctx, admin, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}})
			down := osdRoleUntil(t, ctx, admin, time.Minute, "down and in", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 0 && e.In == 1 })
			store.until(t, time.Minute, "down map", func() bool { return store.top >= down.Epoch })
		}

	}
	prepareRecoveryInterval()
	poolID := setup.createPool(ctx, pool, rule, 1)
	pgid := fmt.Sprintf("%d.0", poolID)
	if split != nil {
		split.requireListeners(t, ctx, admin, id, public, cluster, front, back)
		osdNetworkCommand(t, ctx, controlDir, id, publicPeers)
		split.peer(t, ctx, admin, id, poolID, clusterPeers, cluster, pgInfo, past, store)
		return
	}
	if scenario == replicaScrub {
		exerciseScrub(t, ctx, admin, id, poolID, pgid, scrubEvents)
		return
	}
	exerciseRecovery(t, ctx, admin, id, pool, pgid, payload, backfill, boot, recoveryEvents)
}
