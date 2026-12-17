package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephPausedManagerIntegration pauses the active manager and checks the
// uncertain command result before resuming the fixture daemon.
//
//scenario:covers CLIENT to MON/MGR
//fixture:isolated stops the active MGR process and runs mgr fail; the deferred resume is not followed by a readiness check
func TestCephPausedManagerIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires a disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	options := controltest.NativeOptions(t)
	options.KeepaliveInterval, options.KeepaliveTimeout = time.Second, 3*time.Second
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	command := ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}
	if _, err := c.MgrCommand(ctx, command); err != nil {
		t.Fatal("establish MGR", err)
	}
	client.Of(c).Mu.Lock()
	old, name, id := client.Of(c).Mgr, client.Of(c).MgrMap.Name, client.Of(c).MgrMap.GlobalID
	client.Of(c).Mu.Unlock()
	// A fixture-owned lease that ends with the test's context; its end is
	// deferred before the pause is published, so the fixture refuses a
	// pause it claims after that end.
	deadline, _ := ctx.Deadline()
	lease := testcluster.NewDaemonLease(controlDir, "mgr", name, deadline)
	defer func() {
		resume, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := lease.End(resume, "cleanup"); err != nil {
			t.Error("resume paused fixture MGR", err)
		}
	}()
	if _, err := lease.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	// SIGSTOP leaves the daemon's kernel TCP socket open, but no Messenger
	// reply or keepalive acknowledgment can be produced by the process.
	_, err = c.MgrCommand(ctx, command)
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, messenger.ErrKeepaliveTimeout) || !errors.As(err, &unknown) {
		t.Fatal("paused daemon lost its uncertain liveness result", err)
	}
	if !errors.Is(old.Err(), messenger.ErrKeepaliveTimeout) {
		t.Fatal("old MGR was not terminated for silence", old.Err())
	}
	encoded, _ := json.Marshal(map[string]string{"prefix": "mgr fail", "who": name})
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: encoded}); err != nil {
		t.Fatal("fail paused MGR through native MON command", err)
	}
	for {
		client.Of(c).Mu.Lock()
		changed, signal := client.Of(c).MgrMap.Available && client.Of(c).MgrMap.GlobalID != id, client.Of(c).Changed
		client.Of(c).Mu.Unlock()
		if changed {
			break
		}
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal("standby did not replace the paused MGR", ctx.Err())
		}
	}
	result, err := c.MgrCommand(ctx, command)
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("command on replacement MGR", err)
	}
	t.Logf("paused MGR=%s: open socket silence detected and standby command passed", name)
}

// pausedMonitorSelector exclusively selects the paused-MON cell.
const pausedMonitorSelector = "^TestCephPausedMonitorIntegration$"

// pausedMonitorAuthLifetime is the least remaining AUTH ticket lifetime the
// cell accepts before it pauses a MON: more than any ordinary 12 s ticket and
// less than the 120 s that capability mon-pause gives.
const pausedMonitorAuthLifetime = time.Minute

// One MON process is paused under a fixture lease while the client's MON
// session is on it: the client sees open-socket silence as an uncertain
// liveness result and recovers through another MON. The stock MONs are
// observed natively before the pause (full quorum), while it lasts (the two
// other MONs in a later election) and after the resume (full quorum in a
// later election again), at the same MON map epoch.
//
// A stock MGR on the paused MON stays on it past the pause and then presents
// a reclaim proof from before it, which ordinary 12 s AUTH tickets no longer
// cover, and stops for good. The cell therefore runs only as its own exact
// selection, on a fixture admitted by capability mon-pause, whose 120 s AUTH
// tickets it checks before it pauses anything. The two rows cover each key
// type, address family, runtime and connection mode of the broad rows.
//
//scenario:row mon-mgr.aes256k.ip6.t-pausedmonitor key=aes256k service=aes256k family=6 stress= capabilities=mon-pause
//scenario:row mon-mgr.aes.ip4.crc.host.t-pausedmonitor key=aes service=aes mode=crc family=4 stress= runtime=host capabilities=mon-pause
//scenario:covers CLIENT to MON/MGR
//scenario:covers Daemon-to-daemon
//fixture:isolated pauses one MON; a passing run resumes it and waits for the full native quorum, a failed run does not
func TestCephPausedMonitorIntegration(t *testing.T) {
	if selected := flag.Lookup("test.run"); selected == nil || selected.Value.String() != pausedMonitorSelector {
		t.Skip("the paused-MON cell requires its exclusive selector " + pausedMonitorSelector + " and fixture capability mon-pause")
	}
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires a disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	options := controltest.NativeOptions(t)
	options.ConnectTimeout = time.Second
	options.KeepaliveInterval, options.KeepaliveTimeout = time.Second, 3*time.Second
	dial := options.DialContext
	var blockReconnect atomic.Bool
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(endpoint)
		if blockReconnect.Load() && (role == "mon.a" || role == "mon.b" || role == "mon.c") {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return dial(ctx, network, endpoint)
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}); err != nil {
		t.Fatal("establish MGR before MON pause", err)
	}
	if lifetime := time.Until(c.Snapshot().AuthTicket.Expires); lifetime < pausedMonitorAuthLifetime {
		t.Fatal("paused-MON cell requires fixture capability mon-pause (120 s AUTH tickets); AUTH ticket expires in", lifetime)
	}
	client.Of(c).Mu.Lock()
	old, oldManager := client.Of(c).Mon, client.Of(c).Mgr
	client.Of(c).Mu.Unlock()
	_, role, err := testcluster.SplitPeer(old.RemoteAddr().String())
	name := map[string]string{"mon.a": "a", "mon.b": "b", "mon.c": "c"}[role]
	if err != nil || name == "" {
		t.Fatal("unexpected fixture MON endpoint", old.RemoteAddr())
	}
	names := monitorNames(c)
	baseline, err := nativeQuorum(ctx, c, controlDir, "baseline", names)
	if err != nil {
		t.Fatal("native quorum before the MON pause", err)
	}
	blockReconnect.Store(true)
	// A fixture-owned lease that ends with the test's context; its end is
	// deferred before the pause is published, so the fixture refuses a
	// pause it claims after that end.
	deadline, _ := ctx.Deadline()
	lease := testcluster.NewDaemonLease(controlDir, "mon", name, deadline)
	defer func() {
		resume, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := lease.End(resume, "cleanup"); err != nil {
			t.Error("resume paused fixture MON", err)
		}
	}()
	if _, err := lease.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, messenger.ErrKeepaliveTimeout) || !errors.As(err, &unknown) {
		t.Fatal("paused MON lost its uncertain liveness result", err)
	}
	state := c.Snapshot()
	if state.Monitor.Ready || state.Manager.Ready || !state.Manager.Available || state.Manager.Endpoint == "" || oldManager.Err() != nil {
		t.Fatal("live MGR concealed the MON admission dependency during actual silence", state, oldManager.Err())
	}
	for _, wait := range []func(context.Context) error{c.WaitMonReady, c.WaitMgrReady} {
		short, stop := context.WithTimeout(ctx, 30*time.Millisecond)
		err := wait(short)
		stop()
		if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &unknown) {
			t.Fatal("preparation bypassed unavailable MON admission", err)
		}
	}
	blockReconnect.Store(false)
	if err := fixtureRecoveryRead(ctx, c, false); err != nil {
		t.Fatal("MON command after open socket silence", err)
	}
	client.Of(c).Mu.Lock()
	current := client.Of(c).Mon
	client.Of(c).Mu.Unlock()
	if current == old || current.RemoteAddr().String() == old.RemoteAddr().String() {
		t.Fatal("paused MON connection was reused")
	}
	if err := fixtureRecoveryRead(ctx, c, true); err != nil {
		t.Fatal("MGR command after paused MON recovery", err)
	}
	state = clienttest.AwaitState(t, ctx, c.Snapshot, func(s control.State) bool { return s.Monitor.Ready && s.Manager.Ready })
	if !state.Monitor.Ready || !state.Manager.Ready {
		t.Fatal("public admission state did not recover after actual MON silence", state)
	}
	for _, wait := range []func(context.Context) error{c.WaitMonReady, c.WaitMgrReady} {
		if err := wait(ctx); err != nil {
			t.Fatal("preparation after actual MON silence", err)
		}
	}
	// The paused MON's peers detect its silence on their own: the two others
	// form a later election without it while it stays paused. This is read
	// after the client recovered, so the client is offline no longer than
	// before: past its AUTH ticket its global_id reclaim proof would expire
	// and the MONs refuse it with -13.
	remaining := slices.DeleteFunc(slices.Clone(names), func(n string) bool { return n == name })
	degraded, err := nativeQuorum(ctx, c, controlDir, "degraded", remaining)
	if err != nil || degraded.First.ElectionEpoch <= baseline.Second.ElectionEpoch {
		t.Fatal("native quorum while the MON is paused", baseline.Second.ElectionEpoch, degraded.First.ElectionEpoch, err)
	}
	if _, err := lease.End(ctx, "resume"); err != nil {
		t.Fatal("resume paused fixture MON", err)
	}
	resumed, err := nativeQuorum(ctx, c, controlDir, "resumed", names)
	if err != nil || resumed.First.ElectionEpoch <= degraded.Second.ElectionEpoch {
		t.Fatal("native quorum after the MON resumed", degraded.Second.ElectionEpoch, resumed.First.ElectionEpoch, err)
	}
	t.Logf("paused MON=%s: silence detected, another quorum member served commands; native: election %d leader %s, paused election %d leader %s quorum %v, resumed election %d leader %s, MON map %d",
		name, baseline.Second.ElectionEpoch, baseline.Second.Leader, degraded.Second.ElectionEpoch, degraded.Second.Leader, degraded.Second.Quorum, resumed.Second.ElectionEpoch, resumed.Second.Leader, resumed.Second.MapEpoch)
}
