package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// namedMonTargetReceipt is the fixture's named-mon-target receipt
// (integration/fixture/named_mon_target.go): native "mon dump" and
// "quorum_status" output and the admin socket of the process started as
// mon.c, never read through the Go library.
type namedMonTargetReceipt struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Before   json.RawMessage `json:"before"`
	Dump     json.RawMessage `json:"dump"`
	Quorum   json.RawMessage `json:"quorum"`
	Status   json.RawMessage `json:"status"`
	Debug    json.RawMessage `json:"debug"`
}

type namedMonTargetMember struct {
	Rank        uint32 `json:"rank"`
	Name        string `json:"name"`
	PublicAddrs struct {
		Addrvec []struct {
			Type  string `json:"type"`
			Addr  string `json:"addr"`
			Nonce uint32 `json:"nonce"`
		} `json:"addrvec"`
	} `json:"public_addrs"`
}

type namedMonTargetMap struct {
	Epoch uint32                 `json:"epoch"`
	FSID  string                 `json:"fsid"`
	Mons  []namedMonTargetMember `json:"mons"`
}

func (m namedMonTargetMap) member(name string) (namedMonTargetMember, bool) {
	i := slices.IndexFunc(m.Mons, func(member namedMonTargetMember) bool { return member.Name == name })
	if i < 0 {
		return namedMonTargetMember{}, false
	}
	return m.Mons[i], true
}

// v2 is the member's msgr2 endpoint, as the client dials it.
func (m namedMonTargetMember) v2() string {
	for _, a := range m.PublicAddrs.Addrvec {
		if a.Type == "v2" {
			return a.Addr
		}
	}
	return ""
}

type namedMonTargetView struct {
	receipt namedMonTargetReceipt
	dump    namedMonTargetMap
	before  namedMonTargetMap
	quorum  []string
	status  struct {
		Name   string            `json:"name"`
		Rank   int               `json:"rank"`
		State  string            `json:"state"`
		MonMap namedMonTargetMap `json:"monmap"`
	}
	debug string
}

// namedMonTarget sends one named-mon-target request ("observe <label>",
// "freeze" or "thaw") and decodes the receipt. Admitted is false when the run
// did not declare the fixture capability; nothing else is read then. The
// admin-socket fields are absent while MON c is frozen.
func namedMonTarget(t *testing.T, ctx context.Context, controlDir string, args ...string) namedMonTargetView {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "named-mon-target", "named-mon-target-completed", args...); err != nil {
		t.Fatal("named MON target control", args, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "named-mon-target.json"))
	var view namedMonTargetView
	if err != nil || len(data) > 1<<20 || json.Unmarshal(data, &view.receipt) != nil || view.receipt.Label != args[len(args)-1] {
		t.Fatal("named MON target receipt", args, err)
	}
	if !view.receipt.Admitted {
		return view
	}
	var quorum struct {
		QuorumNames []string `json:"quorum_names"`
	}
	var debug struct {
		DebugNone string `json:"debug_none"`
	}
	frozen := view.receipt.Status == nil && view.receipt.Debug == nil
	if json.Unmarshal(view.receipt.Dump, &view.dump) != nil || view.dump.Epoch == 0 || view.dump.FSID == "" || json.Unmarshal(view.receipt.Quorum, &quorum) != nil ||
		!frozen && (json.Unmarshal(view.receipt.Status, &view.status) != nil || json.Unmarshal(view.receipt.Debug, &debug) != nil || debug.DebugNone == "") ||
		view.receipt.Before != nil && (json.Unmarshal(view.receipt.Before, &view.before) != nil || view.before.Epoch == 0) {
		t.Fatal("named MON target native output", args, string(data))
	}
	view.quorum, view.debug = quorum.QuorumNames, debug.DebugNone
	slices.Sort(view.quorum)
	return view
}

// MonTellTo refuses a live MON whose own map no longer associates the
// requested name with the address the client selected. The fixture, with its
// own CLI, freezes mon.c, removes c from the monmap and adds that exact
// address under the new name d. Once the client's admitted map has d, the
// test holds a MonTellTo(d) at its dial: the client has selected d's address
// and sent nothing. The fixture then thaws the process started as mon.c.
// Pinned v20.2.4 ceph-mon finds its rank by address, rejoins the quorum and,
// finding its address named d, renames it back to c through the leader
// (MMonJoin); the fixture returns once the native map and that process's own
// admin socket show c at the address again. Released, the held dial reaches
// that live MON, whose map has no d, and MonTellTo returns
// ErrMonitorTargetChanged as a known-unsent failure: the daemon's own
// debug_none keeps the value an earlier Tell to c set, not the one the
// refused Tell carried. No other MON is dialed, the primary MON, MGR and
// authentication are unchanged, and afterwards d is unknown and c answers.
// The fixture capability admits the change only for this test, so the broad
// suites skip it.
//
//scenario:row mon-mgr.aes256k.ip4.t-namedmonitortargetchange key=aes256k service=aes256k family=4 stress= capabilities=named-mon-target-change
//scenario:row mon-mgr.aes256k.ip6.t-namedmonitortargetchange key=aes256k service=aes256k family=6 stress= capabilities=named-mon-target-change
//scenario:row mon-mgr.aes256k.ip6.crc.t-namedmonitortargetchange key=aes256k service=aes256k mode=crc family=6 stress= capabilities=named-mon-target-change
//scenario:covers CLIENT to MON/MGR
//fixture:isolated renames MON c's address to d and back through elections and sets debug_none on that daemon; debug_none is not restored
func TestCephNamedMonitorTargetChangeIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" {
		t.Skip("requires the ordinary two-MGR disposable fixture")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	if !namedMonTarget(t, ctx, controlDir, "observe", "admission").receipt.Admitted {
		t.Skip("changing MON membership requires this test alone with fixture capability named-mon-target-change")
	}
	options := integrationOptions(t)
	options.Monitors = options.Monitors[:1]
	// The held dial is part of the named MON's setup, which ConnectTimeout
	// bounds; the native change it is held across includes elections.
	options.ConnectTimeout = 6 * time.Minute
	dial := options.DialContext
	var mu sync.Mutex
	var named []string
	holding := false
	held := make(chan string, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unhold := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unhold)
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if ctx.Value(namedMonProbeKey{}) != nil {
			mu.Lock()
			named = append(named, endpoint)
			hold := holding
			holding = false
			mu.Unlock()
			if hold {
				held <- endpoint
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}
		return dial(ctx, network, endpoint)
	}
	dialed := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), named...)
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := fixtureRecoveryRead(ctx, c, true); err != nil {
		t.Fatal("prepare primary MGR", err)
	}
	initial := c.Snapshot()
	if !initial.Monitor.Ready || !initial.Manager.Ready || initial.Monitor.Endpoint != testcluster.PeerEndpoint("mon.a") {
		t.Fatal("primary sessions did not begin at MON a", initial)
	}
	checkPrimary := func() {
		t.Helper()
		state := c.Snapshot()
		if state.FSID != initial.FSID || state.GlobalID != initial.GlobalID || state.AuthRejection != nil || state.Closed || !state.Monitor.Ready || !state.Manager.Ready || state.Monitor.Endpoint != initial.Monitor.Endpoint || state.Manager.Endpoint != initial.Manager.Endpoint || state.Manager.GlobalID != initial.Manager.GlobalID || state.Manager.Name != initial.Manager.Name {
			t.Fatal("named MON target change changed primary authentication, endpoints or MGR", state)
		}
	}
	clientMap := func(epoch uint32) control.MonitorState {
		t.Helper()
		state := c.Snapshot().Monitor
		for state.MapEpoch < epoch {
			if state, err = c.WaitMonMap(ctx, state.MapEpoch); err != nil {
				t.Fatal("client MON map", epoch, err)
			}
		}
		return state
	}
	probe := context.WithValue(ctx, namedMonProbeKey{}, true)
	setDebug := func(value string) ceph.Command {
		command, err := json.Marshal(map[string]any{"prefix": "config set", "var": "debug_none", "val": []string{value}})
		if err != nil {
			t.Fatal(err)
		}
		return ceph.Command{JSON: command}
	}

	// A Tell to c is applied to that daemon before the change.
	if result, err := c.MonTellTo(probe, "c", setDebug("2/2")); err != nil || result.Code != 0 {
		t.Fatal("named Tell to c before the change", result.Code, result.Message, err)
	}
	baseline := namedMonTarget(t, ctx, controlDir, "observe", "baseline")
	source, ok := baseline.dump.member("c")
	address := source.v2()
	if !ok || address == "" || address != testcluster.PeerEndpoint("mon.c") || baseline.dump.FSID != initial.FSID.String() ||
		baseline.status.Name != "c" || baseline.status.Rank != int(source.Rank) || baseline.debug != "2/2" ||
		!slices.Equal(baseline.quorum, []string{"a", "b", "c"}) || !slices.Equal(dialed(), []string{address}) {
		t.Fatal("native baseline of MON c", baseline.dump, baseline.status.Name, baseline.debug, baseline.quorum, dialed())
	}

	// With c frozen, its address is renamed to d.
	frozen := namedMonTarget(t, ctx, controlDir, "freeze")
	moved, ok := frozen.dump.member("d")
	_, stale := frozen.dump.member("c")
	if frozen.before.Epoch != baseline.dump.Epoch || frozen.dump.Epoch <= baseline.dump.Epoch || frozen.dump.FSID != initial.FSID.String() || stale || !ok ||
		moved.v2() != address || moved.Rank != source.Rank || !slices.Equal(frozen.quorum, []string{"a", "b"}) {
		t.Fatal("native MON map after renaming c's address to d", frozen.before.Epoch, frozen.dump, frozen.quorum)
	}
	observed := clientMap(frozen.dump.Epoch)
	if !slices.Contains(observed.Members, control.MonitorMember{Name: "d", Rank: source.Rank}) ||
		slices.ContainsFunc(observed.Members, func(m control.MonitorMember) bool { return m.Name == "c" }) {
		t.Fatal("client map does not name c's address d", observed)
	}
	checkPrimary()

	mu.Lock()
	holding = true
	mu.Unlock()
	type outcome struct {
		result ceph.Result
		err    error
	}
	done, ended := make(chan outcome, 1), make(chan struct{})
	go func() {
		defer close(ended)
		result, err := c.MonTellTo(probe, "d", setDebug("3/3"))
		done <- outcome{result, err}
	}()
	t.Cleanup(func() {
		unhold()
		select {
		case <-ended:
		case <-time.After(time.Minute):
			t.Error("held named Tell did not end")
		}
	})
	select {
	case endpoint := <-held:
		// The client selected d's address from its admitted map and holds
		// before connecting: no frame has reached any MON.
		if endpoint != address {
			t.Fatal("held named dial selected another address", endpoint, address)
		}
	case got := <-done:
		t.Fatal("named Tell to d ended before its dial", got.err)
	case <-ctx.Done():
		t.Fatal("named Tell to d never dialed", ctx.Err())
	}

	// The thawed process rejoins and names its address c again.
	thawed := namedMonTarget(t, ctx, controlDir, "thaw")
	back, ok := thawed.dump.member("c")
	_, stale = thawed.dump.member("d")
	if thawed.before.Epoch != frozen.dump.Epoch || thawed.dump.Epoch <= frozen.dump.Epoch || thawed.dump.FSID != initial.FSID.String() || stale || !ok ||
		back.v2() != address || back.Rank != source.Rank || !slices.Equal(thawed.quorum, []string{"a", "b", "c"}) {
		t.Fatal("native MON map after the thaw", thawed.before.Epoch, thawed.dump, thawed.quorum)
	}
	if _, stale := thawed.status.MonMap.member("d"); stale || thawed.status.Name != "c" || thawed.status.MonMap.Epoch != thawed.dump.Epoch ||
		thawed.status.Rank != int(source.Rank) || thawed.status.State != "leader" && thawed.status.State != "peon" || thawed.debug != "2/2" {
		t.Fatal("the live process at the address does not serve the restored map with its own configuration", thawed.status, thawed.debug)
	}
	select {
	case got := <-done:
		t.Fatal("held named Tell ended during the native change", got.err)
	default:
	}

	unhold()
	var got outcome
	select {
	case got = <-done:
	case <-ctx.Done():
		t.Fatal("released named Tell did not end", ctx.Err())
	}
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(got.err, control.ErrMonitorTargetChanged) || errors.As(got.err, &unknown) || !knownUnsent(got.result, got.err) ||
		errors.Is(got.err, control.ErrMonitorNotFound) || errors.Is(got.err, messenger.ErrClosed) {
		t.Fatal("live MON target change was not a known-unsent ErrMonitorTargetChanged", got.result.Code, got.err)
	}
	if !slices.Equal(dialed(), []string{address, address}) {
		t.Fatal("refused named Tell dialed another MON", dialed())
	}
	after := namedMonTarget(t, ctx, controlDir, "observe", "after")
	if after.dump.Epoch != thawed.dump.Epoch || after.status.MonMap.Epoch != thawed.dump.Epoch || after.status.Name != "c" || after.debug != "2/2" ||
		!slices.Equal(after.quorum, []string{"a", "b", "c"}) {
		t.Fatal("the refused Tell reached the daemon at the address, or the membership moved again", after.dump.Epoch, after.status.MonMap.Epoch, after.debug, after.quorum)
	}
	checkPrimary()
	for _, mgr := range []bool{false, true} {
		if err := fixtureRecoveryRead(ctx, c, mgr); err != nil {
			t.Fatal("ordinary command after the refused named Tell", mgr, err)
		}
	}

	// The client's own map follows: d is unknown and c answers again.
	restored := clientMap(thawed.dump.Epoch)
	if !slices.Contains(restored.Members, control.MonitorMember{Name: "c", Rank: source.Rank}) {
		t.Fatal("client map did not restore c", restored)
	}
	command := ceph.Command{JSON: []byte(`{"prefix":"mon_status","format":"json"}`)}
	if _, err := c.MonTellTo(probe, "d", command); !errors.Is(err, control.ErrMonitorNotFound) || errors.As(err, &unknown) {
		t.Fatal("removed name d after the change", err)
	}
	result, err := c.MonTellTo(probe, "c", command)
	var status namedMonStatus
	if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &status) != nil || status.Name != "c" || status.Rank != source.Rank || status.Map.FSID != initial.FSID.String() || status.Map.Epoch < thawed.dump.Epoch {
		t.Fatal("named Tell to c after the change", result.Code, err, status)
	}
	if !slices.Equal(dialed(), []string{address, address, address}) {
		t.Fatal("named Tells after the change dialed", dialed())
	}
	checkPrimary()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("MON map %d -> %d -> %d renamed %s from c to d and back; the MonTellTo(d) held between them was refused with ErrMonitorTargetChanged before any Tell, the daemon kept debug_none %s, no other MON was dialed and the primary MON/MGR sessions were preserved",
		baseline.dump.Epoch, frozen.dump.Epoch, thawed.dump.Epoch, address, after.debug)
}
