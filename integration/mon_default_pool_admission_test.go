package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephMonDefaultPoolAdmissionIntegration opens new MON sessions on a
// cluster whose pools have the default hashpspool flag, before and while the
// OSDMap holds a pg_upmap_items entry, as the balancer adds. Every client
// option set, the MDS role and the MON role must be admitted both times. The
// map a default client then receives must equal the native encoding for its
// features. CRUSH is legacy here; TestCephMonRoleIntegration observes the
// tunables bits.
//
//scenario:row mon-admission.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-mondefaultpooladmission key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-long-tickets
//scenario:row mon-admission.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-mondefaultpooladmission key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-long-tickets
//scenario:covers CLIENT to MON/MGR
//scenario:covers Daemon-to-daemon
//scenario:covers Messenger/CephX
//fixture:isolated creates an owned upmap pool that its finish deliberately keeps; opens MON-peer sessions on the stock MONs
func TestCephMonDefaultPoolAdmissionIntegration(t *testing.T) {
	if nativeProfile().OSDProfile != "replicated-pg-v8" || !nativeProfile().blueStore("3") {
		t.Skip("requires opt-in three-BlueStore replicated-pg-v8 native upmap fixture")
	}
	_, _, _, _ = replicatedPGFixture(t) // waits for the three-OSD fixture to be clean
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal("default client on a hashpspool cluster", err)
	}
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)

	var keyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get", "entity": "mon.", "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("stock mon. secret", err)
	}
	monSecret, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	entity := fmt.Sprintf("mds.goadmission%d", time.Now().UnixNano()%1_000_000)
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity,
		"caps": []string{"mon", "allow profile mds"}, "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("MDS credential", err)
	}
	mdsKey, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	var monMap struct {
		Mons []nativeMonEntry `json:"mons"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "mon dump", "format": "json"}), &monMap); err != nil || len(monMap.Mons) == 0 {
		t.Fatal("native MonMap", err)
	}
	target := msgr2Address(t, monMap.Mons[0].Addrs.Addrvec)
	probe, err := base.DialContext(ctx, "tcp", target.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	host := probe.LocalAddr().(*net.TCPAddr).AddrPort()
	_ = probe.Close()
	// Nothing listens here: these sessions are only dialed.
	address := netip.AddrPortFrom(host.Addr().Unmap(), host.Port())
	// A stock MON looks up lossless peers by their full advertised address
	// vector. Each subtest opens a new messenger with no reconnect state.
	var nonce uint32
	admit := func(t *testing.T) {
		nonce++
		advertised := ceph.Address{Type: 2, Nonce: nonce, Endpoint: address}
		for name, change := range map[string]func(*control.Options){
			"default":       func(*control.Options) {},
			"MDS maps":      func(o *control.Options) { o.EnableMDSMaps = true },
			"object hash":   func(o *control.Options) { o.EnableOSD = true },
			"replicated PG": func(o *control.Options) { o.EnableOSD, o.OSDProfile = true, control.OSDProfileReplicatedPG },
			"request v9": func(o *control.Options) {
				o.EnableOSD, o.OSDProfile = true, control.OSDProfileReplicatedPGRequestV9ReplyV8
			},
		} {
			options := integrationOptions(t)
			change(&options)
			c, err := control.Dial(ctx, options)
			if err != nil {
				t.Errorf("client %s: %v", name, err)
				continue
			}
			cleanuptest.Close(c)
		}
		daemon, err := mds.Dial(ctx, mds.Options{Monitors: base.Monitors, Identity: entity, Key: mdsKey, ConnectionMode: base.ConnectionMode,
			ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-mds-role", Addresses: []ceph.Address{advertised},
			ServiceTicketTTL: ttl, DialContext: base.DialContext})
		if err != nil {
			t.Error("MDS role", err)
		} else {
			cleanuptest.Close(daemon)
		}
		endpoint, err := mon.NewEndpoint(mon.EndpointOptions{Rank: 7, Addresses: []ceph.Address{advertised}, ConnectionMode: base.ConnectionMode,
			MonSecret: func() (ceph.Key, bool) { return monSecret, true }, MonPeerCaps: mon.PeerCaps{Text: "allow *"}, Dial: base.DialContext,
			Authorize: func(context.Context, mon.PeerIdentity) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(endpoint)
		if _, err := endpoint.DialMon(ctx, []ceph.Address{target}); err != nil {
			t.Error("MON role to a stock MON", err)
		}
	}

	if _, err := upmapControl(ctx, "prepare"); err != nil {
		t.Fatal("prepare native owned upmap scope", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 180*time.Second)
		defer stop()
		finished, err := upmapControl(cleanup, "finish")
		if c := finished.Scope.Cleanup; err != nil || !finished.Scope.Finished || c == nil || !c.Restored || !c.ObjectsRemoved || len(c.Errors) != 0 {
			t.Errorf("native owned upmap finish unconfirmed: %v %+v", err, c)
		}
	}()
	t.Run("hashpspool", admit)
	mapped, err := upmapControl(ctx, "items")
	if err != nil {
		t.Fatal("native upmap transition", err)
	}
	var dump struct {
		Items []struct {
			PGID string `json:"pgid"`
		} `json:"pg_upmap_items"`
		Pools []struct {
			Name  string `json:"pool_name"`
			Flags uint64 `json:"flags"`
		} `json:"pools"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &dump); err != nil || len(dump.Items) != 1 || len(dump.Pools) == 0 {
		t.Fatal("native OSDMap has no single pg_upmap_items entry", err, len(dump.Items))
	}
	for _, pool := range dump.Pools {
		if pool.Flags&1 == 0 {
			t.Fatal("pool without the default hashpspool flag", pool.Name)
		}
	}
	t.Run("pg_upmap_items", admit)
	client, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(client)
	epoch := mapped.Scope.Epoch
	full, err := osd.RequestMaps(ctx, client, osd.MapRequest{FullFirst: epoch, FullLast: epoch})
	if err != nil || len(full.FullMaps) != 1 {
		t.Fatal("full map with an upmap entry", err, len(full.FullMaps))
	}
	incremental, err := osd.RequestMaps(ctx, client, osd.MapRequest{IncrementalFirst: epoch, IncrementalLast: epoch})
	if err != nil || len(incremental.IncrementalMaps) != 1 {
		t.Fatal("incremental map with an upmap entry", err, len(incremental.IncrementalMaps))
	}
	verifyNativeMonMaps(t, ctx, controlDir, full, incremental)
}
