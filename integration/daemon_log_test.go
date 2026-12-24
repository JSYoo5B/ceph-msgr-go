package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type daemonLogSession interface {
	SendLog(context.Context, []cephmon.LogEntry) error
	Subscribe(context.Context, []cephmon.SubscribeItem) error
}

type daemonLogCase struct {
	role, id, option, value string
	kind                    uint32
}

// TestCephDaemonLogIntegration authenticates three daemon principals without
// booting them. Check both the MON acknowledgement and the sender and text
// in log last, then change a scoped option after the first full snapshot.
// No peer dials the synthetic advertised address.
//
//scenario:row daemon-log.aes256k.ip4.container.t-daemonlog key=aes256k service=aes256k family=4 stress= runtime=container
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated creates daemon keys and changes central configuration for each identity
func TestCephDaemonLogIntegration(t *testing.T) {
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" {
		t.Skip("requires a disposable cluster")
	}
	requireUsableFixture(t, dir)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)
	for _, tc := range []daemonLogCase{
		{"osd", "719", "osd_max_scrubs", "4", ceph.EntityTypeOSD},
		{"mds", "golog", "mds_log_max_events", "1000", ceph.EntityTypeMDS},
		{"mgr", "golog", "mgr_tick_period", "3", ceph.EntityTypeMgr},
	} {
		t.Run(tc.role, func(t *testing.T) {
			ctx, stop := context.WithTimeout(ctx, time.Minute)
			defer stop()
			entity := tc.role + "." + tc.id
			var keys []struct{ Key string }
			if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile " + tc.role, "osd", "allow *", "mds", "allow *", "mgr", "allow *"}, "format": "json"}), &keys); err != nil || len(keys) != 1 {
				t.Fatal("daemon key", err)
			}
			defer func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
			}()
			key, err := ceph.ParseKey(keys[0].Key)
			if err != nil {
				t.Fatal(err)
			}
			addr := []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.50:6800"), Nonce: 1}}
			var session daemonLogSession
			var next func() (*cephmon.LogAck, map[string]string, error)
			var rank int64
			switch tc.kind {
			case ceph.EntityTypeOSD:
				d, err := osd.Dial(ctx, osd.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, DialContext: base.DialContext, PublicAddresses: addr})
				if err != nil {
					t.Fatal(err)
				}
				defer cleanuptest.Close(d)
				h, err := d.Monitor(ctx)
				if err != nil {
					t.Fatal(err)
				}
				session, rank = h, 719
				next = func() (*cephmon.LogAck, map[string]string, error) {
					m, err := h.Next(ctx)
					return m.LogAck, m.Config, err
				}
			case ceph.EntityTypeMDS:
				d, err := mds.Dial(ctx, mds.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, DialContext: base.DialContext, Addresses: addr})
				if err != nil {
					t.Fatal(err)
				}
				defer cleanuptest.Close(d)
				h, err := d.Monitor(ctx)
				if err != nil {
					t.Fatal(err)
				}
				session, rank = h, int64(d.Identity().GlobalID)
				next = func() (*cephmon.LogAck, map[string]string, error) {
					m, err := h.Next(ctx)
					return m.LogAck, m.Config, err
				}
			case ceph.EntityTypeMgr:
				d, err := mgr.Dial(ctx, mgr.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, DialContext: base.DialContext})
				if err != nil {
					t.Fatal(err)
				}
				defer cleanuptest.Close(d)
				h, err := d.Monitor(ctx)
				if err != nil {
					t.Fatal(err)
				}
				session, rank = h, int64(d.Identity().GlobalID)
				next = func() (*cephmon.LogAck, map[string]string, error) {
					m, err := h.Next(ctx)
					return m.LogAck, m.Config, err
				}
			}
			now := time.Now()
			text := fmt.Sprintf("daemon log %s %d", entity, now.UnixNano())
			entry := cephmon.LogEntry{NameType: tc.kind, NameID: tc.id, RankType: uint8(tc.kind), RankNumber: rank, Stamp: ceph.UTime{Seconds: uint32(now.Unix()), Nanoseconds: uint32(now.Nanosecond())}, Sequence: 1, Priority: 1, Channel: "cluster", Message: text}
			if err := session.SendLog(ctx, []cephmon.LogEntry{entry}); err != nil {
				t.Fatal(err)
			}
			for {
				ack, _, err := next()
				if err != nil {
					t.Fatal("log acknowledgement", err)
				}
				if ack != nil {
					if ack.Last != 1 {
						t.Fatal(ack)
					}
					break
				}
			}
			var entries []struct{ Name, Message string }
			if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "log last", "num": 200, "channel": "cluster", "format": "json"}), &entries); err != nil {
				t.Fatal(err)
			}
			found := false
			for _, e := range entries {
				if e.Name == entity && e.Message == text {
					found = true
					break
				}
			}
			if !found {
				t.Fatal("missing cluster log entry", entity)
			}
			if err := session.Subscribe(ctx, []cephmon.SubscribeItem{{What: "config"}}); err != nil {
				t.Fatal(err)
			}
			for {
				_, config, err := next()
				if err != nil {
					t.Fatal("initial config", err)
				}
				if config != nil {
					if config[tc.option] == tc.value {
						t.Fatal("option already set", tc.option)
					}
					break
				}
			}
			defer osdRoleConfig(t, ctx, admin, entity, tc.option, tc.value)()
			for {
				_, config, err := next()
				if err != nil {
					t.Fatal("changed config", err)
				}
				if config[tc.option] == tc.value {
					return
				}
			}
		})
	}
}
