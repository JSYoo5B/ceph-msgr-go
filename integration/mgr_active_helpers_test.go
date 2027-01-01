package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type testManagerRun struct {
	daemon    *mgr.Daemon
	listener  presence.Listener
	admin     *control.Client
	name      string
	addresses []ceph.Address
	stock     string
	stopped   map[string]bool
}

// activeTestManager publishes the Go listener and restores stock management
// before removing its credentials, including on a failed assertion.
func activeTestManager(t *testing.T, ctx context.Context, controlDir string, commands []cephmaps.MgrCommand, authorize func(context.Context, presence.PeerIdentity) error) *testManagerRun {
	t.Helper()
	if _, ok := mgrDaemonDump(t, ctx, controlDir, "active-admission"); !ok {
		t.Skip("requires mgr-daemon-control")
	}
	options := integrationOptions(t)
	admin, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(admin) })
	ttl := runningServiceTicketTTL(t, ctx, admin)
	name := fmt.Sprintf("gomsg%d", time.Now().UnixNano()%1_000_000)
	entity := "mgr." + name
	var local testcluster.ManagerHost
	options.DialContext = local.Capture(options.DialContext)
	daemonOpts, removeKey := scopedManagerOptions(t, ctx, admin, options, entity, ttl)
	t.Cleanup(removeKey)
	daemon, err := mgr.Dial(ctx, daemonOpts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(daemon) })
	gid := daemon.Identity().GlobalID
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating MGR secrets", err)
	}
	bound, err := net.Listen("tcp4", ":0")
	if err != nil {
		t.Fatal(err)
	}
	advertised := []ceph.Address{local.Advertise(t, bound)}
	listener, err := daemon.Listen(presence.ListenerOptions{
		Listener: bound, Addresses: advertised, ConnectionMode: options.ConnectionMode, HandshakeTimeout: 90 * time.Second,
		Authorize: authorize,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(listener) })

	// Become the active MGR. The beacon's mgr_features are the consumer's;
	// with SERVER_OCTOPUS among them a native client's mgr command goes as
	// MMgrCommand.
	const mgrFeatures = 0x3f07fffffffdffff
	beacons := startBeaconLoop(daemon, mgr.Beacon{Metadata: map[string]string{"gotest": "standby"}, Features: mgrFeatures})
	t.Cleanup(func() {
		if err := beacons.close(); err != nil {
			t.Error("beacons", err)
		}
	})
	standby := nextMgrEvent(t, ctx, daemon, "standby", func(e mgr.MapEvent) bool { return e.Role == mgr.RoleStandby })
	stock := waitMgrDump(t, ctx, controlDir, "messages-standby", func(d nativeMgrDump) bool {
		return d.Epoch >= standby.Map.Epoch && d.standby(gid, name)
	})
	managers := stockManagers(stock, gid)
	t.Cleanup(func() {
		_ = beacons.close()
		_ = daemon.Close()
		restoreStockManagers(t, controlDir, admin, &managers, "messages-restored", testManagerIdentity{name, gid})
	})
	managers.Stop(t, ctx, controlDir, admin)
	nextMgrEvent(t, ctx, daemon, "selection", func(e mgr.MapEvent) bool { return e.Role == mgr.RoleActive })
	beacons.set(mgr.Beacon{Available: true, Commands: commands, Addresses: advertised, Metadata: map[string]string{"gotest": "messages"}, Features: mgrFeatures})
	waitMgrDump(t, ctx, controlDir, "messages-available", func(d nativeMgrDump) bool {
		return d.ActiveGID == gid && d.Available && sameNativeAddresses(d.ActiveAddrs.Addrvec, advertised)
	})

	return &testManagerRun{daemon, listener, admin, name, advertised, stock.ActiveName, managers.Stopped}
}

// Check what running daemons report, not just the MON configuration database.
func waitDaemonConfig(t *testing.T, parent context.Context, admin *control.Client, who, key, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 45*time.Second)
	defer cancel()
	raw, err := json.Marshal(map[string]string{"prefix": "config show", "who": who, "key": key})
	if err != nil {
		t.Fatal(err)
	}
	for {
		got, err := admin.MgrCommand(ctx, ceph.Command{JSON: raw})
		if err == nil && strings.TrimSpace(string(got.Data)) == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s %s: expected %q, got %q: %v", who, key, want, got.Data, err)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func waitManagerLogging(t *testing.T, ctx context.Context, admin *control.Client, dir string) {
	t.Helper()
	d := waitMgrDump(t, ctx, dir, "logging", func(d nativeMgrDump) bool { return d.Available && len(d.Standbys) > 0 })
	waitDaemonConfig(t, ctx, admin, "mgr."+d.ActiveName, "debug_ms", "5/5")
	for _, standby := range d.Standbys {
		waitDaemonConfig(t, ctx, admin, "mgr."+standby.Name, "debug_ms", "5/5")
	}
}

// scopedManagerOptions creates the principal for a full MGR daemon.
// Remove it after closing the daemon, while admin is still connected.
func scopedManagerOptions(t *testing.T, ctx context.Context, admin *control.Client, base control.Options, entity string, ttl time.Duration) (mgr.Options, func()) {
	t.Helper()
	key, remove := testcluster.ManagerKey(t, ctx, admin, base.ConnectionMode, entity)
	return mgr.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, DialContext: base.DialContext}, remove
}

func stockManagers(d nativeMgrDump, gid uint64) testcluster.StockManagers {
	names := []string{d.ActiveName}
	for _, standby := range d.Standbys {
		if standby.GID != gid {
			names = append(names, standby.Name)
		}
	}
	return testcluster.StockManagers{Names: names}
}

type testManagerIdentity struct {
	name string
	gid  uint64
}

// Each restart and removal has its own budget. A failed removal must
// still allow the other daemons to be removed and the map to be checked.
func restoreStockManagers(t *testing.T, dir string, admin *control.Client, managers *testcluster.StockManagers, label string, retired ...testManagerIdentity) {
	t.Helper()
	managers.Restart(t, dir)
	for _, daemon := range retired {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		cmd, err := json.Marshal(map[string]string{"prefix": "mgr fail", "who": daemon.name})
		if err == nil {
			_, err = admin.MonCommand(ctx, ceph.Command{JSON: cmd})
		}
		cancel()
		if err != nil {
			t.Error("fail test manager", daemon.name, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	back := waitMgrDump(t, ctx, dir, label, func(d nativeMgrDump) bool {
		if !d.Available || !slices.Contains(managers.Names, d.ActiveName) {
			return false
		}
		for _, daemon := range retired {
			if d.ActiveGID == daemon.gid {
				return false
			}
		}
		return true
	})
	t.Logf("restored stock %s/%d at epoch %d", back.ActiveName, back.ActiveGID, back.Epoch)
}

// nativeMgrAddress is one entry of a native `mgr dump` addrvec.
type nativeMgrAddress struct {
	Type  string `json:"type"`
	Addr  string `json:"addr"`
	Nonce uint32 `json:"nonce"`
}

// nativeMgrDump is the part of the native `ceph mgr dump --format json`
// output this test compares, read by the fixture's own CLI (control
// mgr-daemon-dump), never by the Go library.
type nativeMgrDump struct {
	Epoch       uint32 `json:"epoch"`
	ActiveGID   uint64 `json:"active_gid"`
	ActiveName  string `json:"active_name"`
	Available   bool   `json:"available"`
	ActiveAddrs struct {
		Addrvec []nativeMgrAddress `json:"addrvec"`
	} `json:"active_addrs"`
	Standbys []struct {
		GID  uint64 `json:"gid"`
		Name string `json:"name"`
	} `json:"standbys"`
}

func (d nativeMgrDump) standby(gid uint64, name string) bool {
	return slices.ContainsFunc(d.Standbys, func(s struct {
		GID  uint64 `json:"gid"`
		Name string `json:"name"`
	}) bool {
		return s.GID == gid && s.Name == name
	})
}

// mgrDaemonDump requests one native mgr dump. It reports false when the run
// did not declare the mgr-daemon-control capability.
func mgrDaemonDump(t *testing.T, ctx context.Context, controlDir, label string) (nativeMgrDump, bool) {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-daemon-dump", "mgr-daemon-dump-completed", label); err != nil {
		t.Fatal("native mgr dump", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-daemon-dump.json"))
	var receipt struct {
		Label    string          `json:"label"`
		Admitted bool            `json:"admitted"`
		Dump     json.RawMessage `json:"dump"`
	}
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label {
		t.Fatal("native mgr dump receipt", label, err)
	}
	var dump nativeMgrDump
	if receipt.Admitted && (json.Unmarshal(receipt.Dump, &dump) != nil || dump.Epoch == 0) {
		t.Fatal("native mgr dump content", label, string(receipt.Dump))
	}
	return dump, receipt.Admitted
}

// waitMgrDump repeats native dumps until ok holds.
func waitMgrDump(t *testing.T, ctx context.Context, controlDir, label string, ok func(nativeMgrDump) bool) nativeMgrDump {
	t.Helper()
	for attempt := 1; ; attempt++ {
		dump, _ := mgrDaemonDump(t, ctx, controlDir, fmt.Sprintf("%s-%d", label, attempt))
		if ok(dump) {
			return dump
		}
		select {
		case <-ctx.Done():
			t.Fatalf("native MgrMap did not reach %s: %+v", label, dump)
		case <-time.After(time.Second):
		}
	}
}

func sameNativeAddresses(native []nativeMgrAddress, advertised []ceph.Address) bool {
	if len(native) != len(advertised) {
		return false
	}
	for i, a := range advertised {
		kind := map[uint32]string{1: "v1", 2: "v2"}[a.Type]
		if native[i].Type != kind || native[i].Addr != a.Endpoint.String() || native[i].Nonce != a.Nonce {
			return false
		}
	}
	return true
}

func adminCommand(t *testing.T, ctx context.Context, admin *control.Client, command map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
	if err != nil || result.Code != 0 {
		t.Fatalf("native fixture command %v: code %d %q %v", command["prefix"], result.Code, result.Message, err)
	}
	return result.Data
}

// runningServiceTicketTTL returns the auth_service_ticket_ttl every MON of
// the map runs with, read from each MON's own configuration through a
// daemon-local `config get` tell, and fails unless they agree. The MON
// command `config get <who> <key>` is not that value: it answers from the
// central configuration database or the compiled default
// (ceph/ceph/blob/v20.2.4/src/mon/ConfigMonitor.cc, "config get"), while
// the fixture writes the lifetimes into each daemon's ceph.conf. The
// database therefore reports the one-hour default, and a daemon given it
// applies the 30 s cap of the native refresh rule instead of ttl/4.
func runningServiceTicketTTL(t *testing.T, ctx context.Context, admin *control.Client) time.Duration {
	t.Helper()
	database := strings.Trim(strings.TrimSpace(string(adminCommand(t, ctx, admin, map[string]any{"prefix": "config get", "who": "mon", "key": "auth_service_ticket_ttl"}))), `"`)
	ttl := runningMonitorDuration(t, ctx, admin, "auth_service_ticket_ttl")
	members := admin.Snapshot().Monitor.Members
	t.Logf("auth_service_ticket_ttl: %v on all %d MONs (central configuration database: %q)", ttl, len(members), database)
	return ttl
}

// beaconLoop sends the current beacon every two seconds, the native
// mgr_tick_period, until stopped. Beacon content is the test consumer's.
type beaconLoop struct {
	mu      sync.Mutex
	beacon  mgr.Beacon
	stop    chan struct{}
	done    chan struct{}
	failure error
	sent    int
	last    time.Time
}

// status reports how many beacons were written and when the last one was.
func (l *beaconLoop) status() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return fmt.Sprintf("%d beacons written, last at %s, failure %v", l.sent, l.last.Format(time.RFC3339Nano), l.failure)
}

func startBeaconLoop(daemon *mgr.Daemon, beacon mgr.Beacon) *beaconLoop {
	l := &beaconLoop{beacon: beacon, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(l.done)
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			l.mu.Lock()
			current := l.beacon
			l.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			monitor, err := daemon.Monitor(ctx)
			if err == nil {
				err = monitor.SendBeacon(ctx, current)
			}
			cancel()
			l.mu.Lock()
			if err != nil {
				l.failure = err
				l.mu.Unlock()
				return
			}
			l.sent++
			l.last = time.Now()
			l.mu.Unlock()
			select {
			case <-l.stop:
				return
			case <-tick.C:
			}
		}
	}()
	return l
}

func (l *beaconLoop) set(beacon mgr.Beacon) {
	l.mu.Lock()
	l.beacon = beacon
	l.mu.Unlock()
}

func (l *beaconLoop) close() error {
	select {
	case <-l.stop:
	default:
		close(l.stop)
	}
	<-l.done
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.failure
}

// nextMgrEvent waits for the first event that satisfies ok, logging the
// events it passes over.
func nextMgrEvent(t *testing.T, ctx context.Context, daemon *mgr.Daemon, label string, ok func(mgr.MapEvent) bool) mgr.MapEvent {
	t.Helper()
	monitor, err := daemon.Monitor(ctx)
	for {
		if err != nil {
			t.Fatal(err)
		}
		var msg mgr.ControlMessage
		msg, err = monitor.Next(ctx)
		if errors.Is(err, mgr.ErrMonitorExpired) {
			monitor, err = daemon.Monitor(ctx)
			continue
		}
		if err != nil {
			t.Fatalf("MgrMap event %s: %v", label, err)
		}
		if msg.MgrMap == nil || msg.MgrMap.Stale {
			continue
		}
		event := *msg.MgrMap
		t.Logf("%s MgrMap event: epoch %d null %v role %d active %s/%d available %v addrs %v (MON session %d)", time.Now().Format("15:04:05.000"), event.Map.Epoch, event.Null, event.Role, event.Map.ActiveName, event.Map.ActiveGlobalID, event.Map.Available, event.Map.ActiveAddresses, event.MonitorGeneration)
		if ok(event) {
			return event
		}
	}
}
