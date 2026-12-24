package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func checkMgrOSDTell(t *testing.T, ctx context.Context, run *testManagerRun, base osdFixtureOracle) {
	t.Helper()
	var dump struct {
		OSDs []struct {
			nativeOSDEntry
			UUID string `json:"uuid"`
		} `json:"osds"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, run.admin, map[string]any{"prefix": "osd dump", "format": "json"}), &dump); err != nil || len(dump.OSDs) != 1 || dump.OSDs[0].OSD != 0 || dump.OSDs[0].UUID == "" {
		t.Fatal("expected osd.0 with UUID", err)
	}
	entry := dump.OSDs[0]
	target := osd.Target{ID: 0}
	for _, a := range entry.Addrs.Addrvec {
		if a.Type == "v2" {
			target.Address = fmt.Sprintf("v2:%s/%d", a.Addr, a.Nonce)
		}
	}
	s, err := run.daemon.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal("manager to osd.0", err)
	}
	defer cleanuptest.Close(s)
	tell := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}
	reply, err := s.Command(ctx, tell)
	if err != nil {
		t.Fatal("OSD status", err)
	}
	var status struct {
		Who  *int   `json:"whoami"`
		UUID string `json:"osd_fsid"`
	}
	if err := json.Unmarshal(reply.Data, &status); err != nil || status.Who == nil || *status.Who != 0 || status.UUID != entry.UUID {
		t.Fatal("OSD status differs from map", err, string(reply.Data))
	}
	checkMgrPGQuery(t, ctx, s, base)
	wrong := target
	wrong.ID = 1
	if _, err := run.daemon.OpenOSD(ctx, wrong); !errors.Is(err, messenger.ErrPeerIdentity) {
		t.Fatal("wrong OSD number", err)
	}
	entity := "mgr." + run.name + "ro"
	var created []struct {
		Key string `json:"key"`
	}
	data := adminCommand(t, ctx, run.admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile mgr", "osd", "allow r"}, "format": "json"})
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		adminCommand(t, cleanup, run.admin, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	if err := json.Unmarshal(data, &created); err != nil || len(created) != 1 {
		t.Fatal("read-only manager credential", err)
	}
	key, err := ceph.ParseKey(created[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	o := integrationOptions(t)
	ro, err := mgr.Dial(ctx, mgr.Options{Identity: entity, Key: key, Monitors: o.Monitors, ConnectionMode: o.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(o.ExpectedFSID), DialContext: o.DialContext, ServiceTicketTTL: runningServiceTicketTTL(t, ctx, run.admin)})
	if err != nil {
		t.Fatal("read-only manager", err)
	}
	defer cleanuptest.Close(ro)
	restricted, err := ro.OpenOSD(ctx, target)
	if err != nil {
		t.Fatal("read-only manager to osd.0", err)
	}
	defer cleanuptest.Close(restricted)
	denied, err := restricted.Command(ctx, tell)
	var refusal *ceph.CommandError
	if !errors.As(err, &refusal) || refusal.Code != -13 || denied.Code != -13 {
		t.Fatal("expected EACCES", denied.Code, err)
	}
	t.Log("MGR tell matched osd.0 UUID, rejected wrong target and received EACCES with allow r")
}

func checkMgrPGQuery(t *testing.T, ctx context.Context, s *mgr.OSDSession, base osdFixtureOracle) {
	t.Helper()
	pg := osd.CommandPG{Primary: base.PrimaryID, Pool: uint64(base.Pool), Seed: base.PG, MapEpoch: base.Epoch}
	pgid := fmt.Sprintf("%d.%x", pg.Pool, pg.Seed)
	query := fmt.Sprintf(`{"prefix":"query","pgid":%q}`, pgid)
	native := nativeOSDCommand(t, ctx, osdCommandNativeInput{PGID: pgid, Command: query, Timeout: 5})
	reply, err := s.PGCommand(ctx, pg, ceph.Command{JSON: []byte(query)})
	if native.Code != 0 || err != nil || reply.Submission.PG == nil || *reply.Submission.PG != pg {
		t.Fatalf("PG %s query: native code %d, manager submission %+v, error %v", pgid, native.Code, reply.Submission.PG, err)
	}
	for name, data := range map[string][]byte{"librados": native.Data, "manager": reply.Data} {
		var result struct {
			Info   struct{ PGID string }
			Acting []int32
			State  string
		}
		if err := json.Unmarshal(data, &result); err != nil || result.Info.PGID != pgid || !slices.Equal(result.Acting, base.Acting) || !slices.Contains(strings.Split(result.State, "+"), "active") {
			t.Fatalf("%s query for %s, expected acting %v, got %+v: %v", name, pgid, base.Acting, result, err)
		}
	}
	t.Logf("manager and librados queried active PG %s with acting %v", pgid, base.Acting)
}
