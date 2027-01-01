package integration_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	daemonosd "github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephDaemonPrimaryOverrideIntegration admits fresh MDS and OSD principals
// to the MON and the remapped OSD without booting either daemon.
//
//spec:live MDS daemon object traffic
//spec:live OSD daemon outgoing object operations
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8
//scenario:covers Daemon-to-daemon
func TestCephDaemonPrimaryOverrideIntegration(t *testing.T) {
	withPrimaryOverride(t, func(ctx context.Context, admin *control.Client, target osd.Target, _ uint32) {
		options := admissionMDSOptions(t, ctx, admin)
		d, err := mds.Dial(ctx, options)
		if err != nil {
			t.Fatal("MDS to MON", err)
		}
		defer cleanuptest.Close(d)
		peer, err := d.OpenOSD(ctx, target)
		if err != nil {
			t.Fatal("MDS to OSD", err)
		}
		defer cleanuptest.Close(peer)
		const reef = 1<<ceph.FeatureServerReef | 1<<ceph.FeatureServerMimic | 1<<ceph.FeatureServerJewel
		if d.State().Monitor.Features&reef != reef || peer.Features()&reef != reef {
			t.Fatal("MDS missing SERVER_REEF")
		}

		stock := osdRoleDump(t, ctx, admin)
		role, err := daemonosd.Dial(ctx, admissionOSDOptions(t, ctx, admin, stock.MaxOSD+50))
		if err != nil {
			t.Fatal("OSD to MON", err)
		}
		defer cleanuptest.Close(role)
		objecter, err := role.OpenOSD(ctx, target)
		if err != nil {
			t.Fatal("OSD to OSD", err)
		}
		defer cleanuptest.Close(objecter)
		if role.State().Monitor.Features&reef != reef || objecter.Features()&reef != reef {
			t.Fatal("OSD missing SERVER_REEF")
		}
	})
}

func admissionAddress(t *testing.T, ctx context.Context, base control.Options) []ceph.Address {
	t.Helper()
	c, err := base.DialContext(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	local := c.LocalAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
	l, err := net.Listen("tcp", net.JoinHostPort(local.String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(l) })
	return []ceph.Address{{Type: 2, Nonce: uint32(time.Now().UnixNano()) | 1, Endpoint: l.Addr().(*net.TCPAddr).AddrPort()}}
}

func admissionMDSOptions(t *testing.T, ctx context.Context, admin *control.Client) mds.Options {
	t.Helper()
	base := integrationOptions(t)
	name := fmt.Sprintf("mds.admission%d", time.Now().UnixNano())
	key, err := testcluster.CreateKey(ctx, admin, base.ConnectionMode, name, "mon", "allow profile mds", "osd", "allow rwx", "mds", "allow", "mgr", "allow profile mds")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": name})
	})
	return mds.Options{Monitors: base.Monitors, Identity: name, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: runningServiceTicketTTL(t, ctx, admin),
		Addresses: admissionAddress(t, ctx, base), DialContext: base.DialContext}
}
