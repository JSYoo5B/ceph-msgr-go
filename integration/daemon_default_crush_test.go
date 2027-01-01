package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	client "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephDaemonDefaultCrushIntegration starts an OSD on the MON's original
// map and compares admission with and without the consumer's CRUSH claim.
// Both daemon objecters read a missing object in an empty replicated pool.
// The OSD identity also dials the stock cluster and heartbeat messengers.
//
//spec:live MDS daemon object traffic
//spec:live OSD daemon outgoing object operations
//spec:live OSD daemon control and heartbeat
//ceph:cluster capabilities=osd-default-crush
//scenario:covers Daemon-to-daemon
func TestCephDaemonDefaultCrushIntegration(t *testing.T) {
	base := integrationOptions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if dir := os.Getenv("CEPH_MSGR_CONTROL_DIR"); dir == "" || !addDefaultCrushOSD(t, ctx, dir) {
		t.Skip("needs default CRUSH")
	}
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(admin) })
	requireDefaultCrush(t, ctx, admin)
	var floor struct {
		Release string `json:"require_osd_release"`
	}
	raw := adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"})
	if err := json.Unmarshal(raw, &floor); err != nil || (floor.Release != "tentacle" && floor.Release != "umbrella") {
		t.Fatal("need Tentacle or Umbrella OSDs", floor.Release, err)
	}
	t.Logf("require_osd_release=%s", floor.Release)
	dump := osdRoleDump(t, ctx, admin)
	stock, ok := dump.osd(0)
	if !ok || stock.Up != 1 {
		t.Fatal("missing stock osd.0")
	}
	target := client.Target{ID: 0, Address: formatAddress(nativeV2Address(t, stock.Public.Addrvec))}
	req := admissionRead(t, ctx, admin)
	mopts := admissionMDSOptions(t, ctx, admin)
	oopts := admissionOSDOptions(t, ctx, admin, dump.MaxOSD+50)
	for _, enabled := range []bool{false, true} {
		mopts.EnableOSDDefaultCrush = enabled
		oopts.EnableOSDDefaultCrush = enabled
		t.Run(fmt.Sprintf("MDS-enabled-%t", enabled), func(t *testing.T) {
			d, err := mds.Dial(ctx, mopts)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(d)
			p, err := d.OpenOSD(ctx, target)
			if !enabled {
				if !errors.Is(err, ceph.ErrFeatures) {
					t.Fatal("expected MDS feature refusal", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(p)
			reply, err := p.Request(ctx, req)
			checkAdmissionRead(t, p.Features(), reply, err)
		})
		t.Run(fmt.Sprintf("OSD-enabled-%t", enabled), func(t *testing.T) {
			d, err := osd.Dial(ctx, oopts)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(d)
			p, err := d.OpenOSD(ctx, target)
			if !enabled {
				if !errors.Is(err, ceph.ErrFeatures) {
					t.Fatal("expected OSD feature refusal", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(p)
			reply, err := p.Request(ctx, osd.ObjectRequest{Request: req})
			checkAdmissionRead(t, p.Features(), reply.Reply, err)
			cluster, err := d.Cluster(osd.ClusterOptions{Addresses: admissionAddress(t, ctx, base), ConnectionMode: base.ConnectionMode, Authorize: func(_ context.Context, id osd.ClusterIdentity) error {
				if !id.Dialed || id.PeerID != 0 {
					return errors.New("unexpected cluster identity")
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(cluster)
			peer, err := cluster.Dial(ctx, nativeOSDAddresses(t, stock.Cluster.Addrvec))
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(peer)
			checkDaemonCrush(t, peer.Identity().Features)
			hb, err := d.DialHeartbeat(ctx, osd.HeartbeatFront, 0, nativeV2Address(t, stock.HBFront.Addrvec), oopts.PublicAddresses)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(hb)
			checkDaemonCrush(t, hb.Identity().Features)
		})
	}
}

func checkDaemonCrush(t *testing.T, features uint64) {
	t.Helper()
	const want = defaultCrushFeatures | 1<<ceph.FeatureCrushTunables5
	if features&want != want {
		t.Fatalf("missing negotiated CRUSH bits %#x", want&^features)
	}
}

func checkAdmissionRead(t *testing.T, features uint64, reply client.Reply, err error) {
	t.Helper()
	checkDaemonCrush(t, features)
	var server *client.Error
	if !errors.As(err, &server) || server.Code != -2 || reply.Code != -2 || reply.Transaction == 0 {
		t.Fatal("expected ENOENT for empty pool", err, reply.Code)
	}
}

func admissionRead(t *testing.T, ctx context.Context, admin *control.Client) client.Request {
	t.Helper()
	const pool = "admission-read"
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": pool, "pool_type": "replicated", "pg_num": 1, "pgp_num": 1, "autoscale_mode": "off"})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		defer osdRoleConfig(t, cleanup, admin, "mon", "mon_allow_pool_delete", "true")()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd pool rm", "pool": pool, "pool2": pool, "yes_i_really_really_mean_it": true})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool set", "pool": pool, "var": "size", "val": "1", "yes_i_really_mean_it": true})
	p, err := recoveryObjectPlacement(ctx, admin, pool, "absent")
	if err != nil || p.Primary != 0 {
		t.Fatal("native placement", p, err)
	}
	return client.Request{ClientIncarnation: 1, MapEpoch: p.Epoch, Object: client.Object{Pool: p.PoolID, Hash: p.Hash, Name: p.Object}, Operations: []client.Operation{{Code: client.Read, Length: 1}}}
}

// A service identity outside the map can dial peers without booting a PG.
func admissionOSDOptions(t *testing.T, ctx context.Context, admin *control.Client, id int) osd.Options {
	t.Helper()
	base := integrationOptions(t)
	name := fmt.Sprintf("osd.%d", id)
	key, err := testcluster.CreateKey(ctx, admin, base.ConnectionMode, name, "mon", "allow profile osd", "osd", "allow *", "mgr", "allow profile osd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": name})
	})
	return osd.Options{Monitors: base.Monitors, Identity: name, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: runningServiceTicketTTL(t, ctx, admin),
		PublicAddresses: admissionAddress(t, ctx, base), DialContext: base.DialContext}
}
