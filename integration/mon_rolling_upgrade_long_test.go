package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type rollingStep struct {
	Action, Daemon, Version string
	Epoch                   uint32
	Minimum                 uint8
	Required                string
	MgrGID                  uint64
	FSCID                   int32
	MDS                     string
	GID                     uint64
	State                   string
}

func rollingReplace(t *testing.T, ctx context.Context, dir, action string, index int) rollingStep {
	t.Helper()
	t.Logf("upgrade %s", action)
	if err := testcluster.RequestControl(ctx, dir, "rolling-upgrade", "rolling-upgrade-completed", action); err != nil {
		t.Fatal(action, err)
	}
	var history []rollingStep
	data, err := os.ReadFile(filepath.Join(dir, "rolling-upgrade.json"))
	if err != nil || json.Unmarshal(data, &history) != nil || len(history) != index+1 || history[index].Action != action {
		t.Fatal("upgrade receipt", action, err)
	}
	s := history[index]
	if s.Epoch == 0 || s.Minimum == 0 || s.Required == "" || s.GID == 0 || s.MgrGID == 0 || s.MDS == "" ||
		(index > 0 && action != "active" && (s.Daemon == "" || s.Version != os.Getenv("CEPH_MSGR_ROLLING_TO"))) {
		t.Fatal("incomplete upgrade", s)
	}
	return s
}

// Write a growing prefix and compare both the previous and new acknowledged
// value with librados. Re-resolve the primary after every topology change.
func rollingWrite(t *testing.T, ctx context.Context, c *control.Client, name string, before, after []byte) {
	t.Helper()
	entry := replicatedPGNative(t, ctx, name)
	if entry.Actual.Code != 0 || !bytes.Equal(entry.Actual.Data, before) {
		t.Fatal("lost previous write", entry.Actual)
	}
	route := entry.Placement
	o := replicatedPGConnection(t, c, ctx, route)
	defer cleanuptest.Close(o)
	request := replicatedPGRequest(route, osd.Operation{Code: osd.WriteFull, Length: uint64(len(after)), Data: after})
	request.ClientIncarnation = 71
	reply, err := o.Request(ctx, request)
	if err != nil {
		t.Fatal("rolling write", err)
	}
	checkReplicatedPGReply(t, reply, route)
	observed := replicatedPGNative(t, ctx, name).Actual
	if observed.Code != 0 || !bytes.Equal(observed.Data, after) || observed.Version != reply.UserVersion || observed.Version <= entry.Actual.Version {
		t.Fatal("native readback differs", observed, reply.UserVersion)
	}
}

// TestCephRollingUpgradeIntegration keeps one client and both MON streams
// through a rolling upgrade. Service registration and CephFS reconnect are
// explicit application actions on that same client. Check the global ID,
// MON tell, log and configuration updates, service reports and rank renewal.
// Compare acknowledged writes through librados on one retained BlueStore
// OSD. No inode operation is checked against a native readback.
//
//spec:live MON subscriptions
//spec:live MON/MGR commands
//spec:live MGR service registration
//spec:live MDS/CephFS transport
//spec:live OSD operations
//mixed:cluster ceph=19.2.8 upgrade_ceph=21.2.2 osd=1 osd_store=bluestore osd_profile=replicated-pg-reply-v8 manual=1
//mixed:cluster ceph=17.2.8 upgrade_ceph=19.2.8 osd=1 osd_store=bluestore osd_profile=replicated-pg-reply-v8 manual=1
//scenario:covers CLIENT to MON/MGR
//scenario:covers CLIENT to OSD
//scenario:covers CLIENT to MDS/CephFS
func TestCephRollingUpgradeIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_ROLLING_TO") == "" {
		t.Skip("requires a retained rolling upgrade fixture")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	options := integrationOptions(t)
	options.EnableOSD, options.EnableMDS, options.EnableCephFS, options.EnableMgrService = true, true, true, true
	options.OSDProfile = control.OSDProfileReplicatedPGReplyV8
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	initial := c.Snapshot()
	logs, err := c.WatchLogs(ctx, control.LogOptions{StartVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(logs)
	configs, err := c.WatchConfig(ctx, control.ConfigOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(configs)
	var base osdFixtureOracle
	data, err := os.ReadFile(filepath.Join(dir, "osd-oracle.json"))
	if err != nil || json.Unmarshal(data, &base) != nil {
		t.Fatal("missing base placement", err)
	}
	value := []byte("rolling")
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: value}, Reserve: 1})
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 40*time.Second)
		defer stop()
		if !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
			t.Error("owned object cleanup")
		}
	}()
	if len(owned.Objects) == 0 {
		t.Fatal("missing owned object")
	}
	registration := mgrservice.Options{Service: "ceph-msgr-go", Daemon: "rolling", Metadata: map[string]string{"role": "rolling"}}
	svc, err := mgrservice.Open(ctx, c, registration)
	if err != nil {
		t.Fatal("service", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if svc != nil {
			_ = svc.Close(cleanup)
		}
	}()
	sessionOpts := mds.SessionOptions{Metadata: map[string]string{"entity_id": "test", "hostname": "rolling", "root": "/"}, RenewInterval: 3 * time.Second}
	var session *mds.Session
	var conn *mds.Connection
	defer func() {
		if conn != nil {
			cleanuptest.Close(conn)
		}
	}()
	var previous rollingStep
	for i, action := range []string{"initial", "mon-a", "mon-b", "mon-c", "mgr-a", "mgr-b", "osd", "mds", "active"} {
		s := rollingReplace(t, ctx, dir, action, i)
		step, stop := context.WithTimeout(ctx, 2*time.Minute)
		target := mds.Target{FilesystemID: s.FSCID, Address: s.MDS}
		switch action {
		case "initial":
			conn, err = mds.Open(step, c, target)
			if err != nil {
				t.Fatal("initial MDS", err)
			}
			session, err = conn.OpenSession(step, sessionOpts)
			if err != nil {
				t.Fatal("open session", err)
			}
			if _, err = session.WaitOpen(step); err != nil {
				t.Fatal("wait session", err)
			}
		case "mds":
			if s.GID == previous.GID || s.State != "up:reconnect" {
				t.Fatal("MDS did not restart", s)
			}
			_ = conn.Close()
			reconnect := cephfsReconnect{client: c, target: target, lost: session, options: sessionOpts}
			session, _, err = reconnect.open(step, &conn)
			if err != nil {
				t.Fatal("reconnect", err)
			}
			previous = s
			stop()
			continue
		default:
			if s.GID != previous.GID || s.State != "up:active" {
				t.Fatal("unexpected rank", s)
			}
		}
		// The new MonMap must not enable fscrypt on the old rank.
		if action == "mon-c" && testcluster.ReleaseOf(t, "mds").Number == 17 {
			if err := session.SendCaps(step, cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: 1, FscryptFile: []byte{1}}, 1); !errors.Is(err, ceph.ErrRelease) {
				t.Fatal("Quincy fscrypt update", err)
			}
		}
		if _, err = session.Renew(step); err != nil {
			t.Fatal(action, "renew rank session", err)
		}
		if err = c.WaitMonReady(step); err != nil {
			t.Fatal(action, "MON ready", err)
		}
		mon, err := c.WaitMonMap(step, s.Epoch-1)
		if err != nil || mon.MinimumRelease != s.Minimum {
			t.Fatal(action, "MON floor", mon, err)
		}
		reply, err := c.MonTell(step, ceph.Command{JSON: []byte(`{"prefix":"version","format":"json"}`)})
		var version tellVersion
		if err != nil || reply.Code != 0 || json.Unmarshal(reply.Data, &version) != nil || version.Version == "" {
			t.Fatal(action, "MON tell", err)
		}
		waitClientState(t, c, step, func(state control.State) bool { return state.Manager.Available && state.Manager.GlobalID == s.MgrGID })
		// Losing the MON connection can retire a service handle even
		// while the same MGR remains active. Reopen only after it has
		// terminated and before submitting this step's report.
		if i != 0 && (previous.MgrGID != s.MgrGID || svc.Err() != nil) {
			select {
			case <-svc.Done():
			case <-step.Done():
				t.Fatal("registration survived manager loss")
			}
			if svc.Err() == nil {
				t.Fatal("manager loss without terminal cause")
			}
			t.Logf("%s: reopening terminated service registration (manager changed=%t): %v", action, previous.MgrGID != s.MgrGID, svc.Err())
			if err = c.WaitMgrReady(step); err != nil {
				t.Fatal("new MGR", err)
			}
			svc, err = mgrservice.Open(step, c, registration)
			if err != nil {
				t.Fatal("re-register service", err)
			}
		}
		status := map[string]string{"state": action}
		if err = svc.Report(step, mgrservice.Report{Status: status}); err != nil {
			t.Fatal(action, "service report", err)
		}
		if !serviceWatch(t, step, registration.Service, registration.Daemon, "present", registration.Metadata, status, nil).ServiceMatched {
			t.Fatal(action, "service status absent")
		}
		marker := "rolling-" + action
		publishLogOnce(t, step, c, marker)
		waitLogEntry(t, step, logs, marker)
		setting := strconv.Itoa(41 + i)
		configMutationOnce(t, step, c, map[string]any{"prefix": "config set", "who": "client.test", "name": configFixtureOption, "value": setting})
		waitEffectiveConfig(t, step, configs, map[string]string{configFixtureOption: setting})
		next := append(bytes.Clone(value), marker...)
		rollingWrite(t, step, c, owned.Objects[0], value, next)
		value = next
		state := c.Snapshot()
		if state.FSID != initial.FSID || state.GlobalID == 0 || state.GlobalID != initial.GlobalID || state.GlobalID != session.Status().GlobalID {
			t.Fatal(action, "client identity changed")
		}
		t.Logf("%s verified MON minimum=%d require_osd_release=%s bytes=%d same global ID", action, s.Minimum, s.Required, len(value))
		previous = s
		stop()
	}
}
