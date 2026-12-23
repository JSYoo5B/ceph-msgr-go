package integration_test

import (
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// MapVersion's newest committed version equals the map epoch the native
// client's MON dump commands report, for the OSD, MON and filesystem maps.
//
//scenario:covers CLIENT to MON/MGR
//fixture:shareable reads map versions from the Go client and the native oracle only
func TestCephMonMapVersionIntegration(t *testing.T) {
	fixture := osdFixture
	if isReplicatedPGFixtureProfile() {
		fixture = replicatedPGFixture
	}
	c, _, _, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	for _, tc := range []struct {
		kind control.MapKind
		key  string
	}{{control.OSDMapKind, "osdmap"}, {control.MonMapKind, "monmap"}, {control.FSMapKind, "fsmap"}, {control.MDSMapKind, "fsmap"}} {
		deadline := time.Now().Add(60 * time.Second)
		for {
			got, err := c.MapVersion(ctx, tc.kind)
			if err != nil {
				t.Fatal(tc.kind, err)
			}
			native := nativePool(t, ctx, "versions", map[string]any{}).Epochs[tc.key]
			if got.Oldest == 0 || got.Oldest > got.Newest {
				t.Fatal("implausible range", tc.kind, got)
			}
			if got.Newest == native {
				t.Logf("%s: newest %d (native %d), oldest %d", tc.kind, got.Newest, native, got.Oldest)
				break
			}
			if !pollAgain(deadline, time.Second) {
				t.Fatalf("%s: Go newest %d never matched native epoch %d", tc.kind, got.Newest, native)
			}
		}
	}
	// Peons answer MMonGetVersion from their own committed state; every
	// monitor converges on the native epoch.
	peons := 0
	for _, pinned := range pinnedMonitorClients(t, ctx, c) {
		if !pinned.Leader {
			peons++
		}
		deadline := time.Now().Add(30 * time.Second)
		got, native := pinnedOSDEpochs(func() uint64 {
			version, err := pinned.MapVersion(ctx, control.OSDMapKind)
			if err != nil {
				t.Fatal(pinned.Seed, err)
			}
			return version.Newest
		}, func() uint64 {
			return nativePool(t, ctx, "versions", map[string]any{}).Epochs["osdmap"]
		}, func() bool { return pollAgainContext(ctx, deadline, time.Second) })
		if got == 0 || got != native {
			t.Fatalf("%s: newest %d never matched native %d", pinned.Seed, got, native)
		}
	}
	if peons == 0 {
		t.Fatal("no monitor was a peon")
	}
}

// Refresh both observations on every attempt. The map may advance
// between reads, leaving a cached native epoch permanently behind.
func pinnedOSDEpochs(readGo, readNative func() uint64, retry func() bool) (uint64, uint64) {
	for {
		got, native := readGo(), readNative()
		if got == native && native != 0 || !retry() {
			return got, native
		}
	}
}

func TestPinnedOSDEpochRefresh(t *testing.T) {
	// First the Go monitor is behind, then it advances past the first
	// native observation before the next pair of reads.
	attempt := 0
	got, native := pinnedOSDEpochs(func() uint64 { return []uint64{7, 9}[attempt] },
		func() uint64 { return []uint64{8, 9}[attempt] },
		func() bool { attempt++; return attempt < 2 })
	if got != 9 || native != 9 {
		t.Fatal("failed to observe convergence", got, native)
	}
}

// MMonGetVersion and MStatfs sent to a peon while the leader is stopped are
// answered once the remaining monitors re-elect; the stopped leader is
// restarted and the election settled on every path.
//
// The stock MONs' own quorum is observed natively in each phase: the full
// quorum and its leader before the stop (the leader the Go client read), the
// two remaining MONs in a later election under another leader while the
// leader is stopped, and the full quorum in a later election again after the
// restart, each with the same MON map epoch. Native OSD map epochs bracket
// the versions the peon answered.
//
//scenario:covers CLIENT to MON/MGR
//scenario:covers Daemon-to-daemon
//fixture:shareable stops the leader MON, restarts it and waits for a settled full quorum (cleanup does the same)
func TestCephMonMapVersionLeaderStopIntegration(t *testing.T) {
	fixture := osdFixture
	if isReplicatedPGFixtureProfile() {
		fixture = replicatedPGFixture
	}
	c, _, _, _ := fixture(t)
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	// The ordinary helper calls retain the default drain window. This test's
	// subject clients allow one election to finish on their admitted session
	// even when short-ticket renewal replaces it meanwhile; no request retries.
	clients := pinnedMonitorClients(t, ctx, c, leaderStopMonitorOptions)
	var peon *pinnedMonitorClient
	for i := range clients {
		if !clients[i].Leader {
			peon = &clients[i]
			break
		}
	}
	status := fixtureQuorum(t, ctx, c, true)
	if peon == nil {
		t.Fatal("missing peon")
	}
	subjectBefore := peon.Snapshot()
	t.Logf("leader-stop subject seed=%s endpoint=%s GID=%d setup/drain budget=%s; operation context remains 240s",
		peon.Seed, subjectBefore.Monitor.Endpoint, subjectBefore.GlobalID, leaderStopMONDrainBudget)
	monState := c.Snapshot().Monitor
	baseline, err := nativeMonitorElection(ctx, c, controlDir, "baseline", monState, monState.Members)
	if err != nil || baseline.Second.Leader != status.Leader {
		t.Fatal("native baseline quorum and the leader the Go client read", status.Leader, baseline.Second.Leader, err)
	}
	nativeBefore := nativePool(t, ctx, "versions", map[string]any{}).Epochs
	stopped := true
	defer func() {
		if !stopped {
			return
		}
		restore, stop := context.WithTimeout(context.Background(), 180*time.Second)
		defer stop()
		if err := testcluster.ControlDaemon(restore, controlDir, "start", "mon", status.Leader); err != nil {
			markFixtureUnusable(t, controlDir, "stopped leader MON did not restart")
			return
		}
		if _, err := settleNativeMonitorElection(restore, c, controlDir, "restarted", monState, monState.Members); err != nil {
			markFixtureUnusable(t, controlDir, "election did not settle after the leader restart")
		}
	}()
	if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mon", status.Leader); err != nil {
		t.Fatal("stop leader", err)
	}
	started := time.Now()
	version, err := peon.MapVersion(ctx, control.OSDMapKind)
	assertLeaderStopClientIdentity(t, peon.Client, subjectBefore, "map version during election")
	if err != nil || version.Newest == 0 {
		t.Fatal("map version through a peon during the election", err)
	}
	stat, err := peon.Statfs(ctx, nil)
	assertLeaderStopClientIdentity(t, peon.Client, subjectBefore, "statfs during election")
	if err != nil || stat.KB == 0 {
		t.Fatal("statfs through a peon during the election", err)
	}
	t.Logf("map version %d and statfs answered %s after the leader stopped (peon lease still valid)", version.Newest, time.Since(started).Round(time.Millisecond))
	// Past the peon's lease the requests wait for the re-election.
	time.Sleep(6 * time.Second)
	waited := time.Now()
	v, err := peon.MapVersion(ctx, control.OSDMapKind)
	assertLeaderStopClientIdentity(t, peon.Client, subjectBefore, "map version after lease")
	if err != nil || v.Newest < version.Newest {
		t.Fatal("map version through a peon after its lease", err)
	}
	st, err := peon.Statfs(ctx, nil)
	assertLeaderStopClientIdentity(t, peon.Client, subjectBefore, "statfs after lease")
	if err != nil || st.KB == 0 {
		t.Fatal("statfs through a peon after its lease", err)
	}
	t.Logf("after the lease: answered in %s", time.Since(waited).Round(time.Millisecond))
	remaining := slices.DeleteFunc(slices.Clone(monState.Members), func(m control.MonitorMember) bool { return m.Name == status.Leader })
	degraded, err := nativeMonitorElection(ctx, c, controlDir, "degraded", monState, remaining)
	if err != nil {
		t.Fatal("native quorum while the leader is stopped", err)
	}
	nativeDuring := nativePool(t, ctx, "versions", map[string]any{}).Epochs
	if nativeDuring["monmap"] != nativeBefore["monmap"] || version.Newest < nativeBefore["osdmap"] || v.Newest < version.Newest || v.Newest > nativeDuring["osdmap"] {
		t.Fatal("peon map versions outside the native epochs around them", nativeBefore, version.Newest, v.Newest, nativeDuring)
	}
	if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mon", status.Leader); err != nil {
		t.Fatal("restart leader", err)
	}
	stopped = false
	restored, err := nativeMonitorElection(ctx, c, controlDir, "restarted", monState, monState.Members)
	if err == nil {
		err = monitorPhases(baseline, degraded, restored, status.Leader)
	}
	if err != nil {
		t.Fatal("native quorum across the leader stop", err)
	}
	t.Logf("native quorum: baseline election %d leader %s; degraded election %d leader %s quorum %v; restarted election %d leader %s; MON map %d",
		baseline.Second.ElectionEpoch, baseline.Second.Leader, degraded.Second.ElectionEpoch, degraded.Second.Leader, degraded.Second.Quorum, restored.Second.ElectionEpoch, restored.Second.Leader, monState.MapEpoch)
	native := nativePool(t, ctx, "versions", map[string]any{}).Epochs["osdmap"]
	if again, err := peon.MapVersion(ctx, control.OSDMapKind); err != nil || again.Newest < version.Newest || again.Newest != native {
		t.Fatal("map version after the restart", again, native, err)
	}
	assertLeaderStopClientIdentity(t, peon.Client, subjectBefore, "map version after restart")
}
