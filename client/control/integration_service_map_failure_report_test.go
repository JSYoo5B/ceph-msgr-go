package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// serviceMapFailureReportSelector exclusively selects the failure-report
// control.
const serviceMapFailureReportSelector = "^TestCephMonServiceMapLifecycleFailureReportIntegration$"

// TestCephMonServiceMapLifecycleFailureReportIntegration is the control of
// the ServiceMap lifecycle cell's failure report: the report must hold its
// independent observations when a lifecycle read actually fails on a live
// cluster, not only in the cluster-free tests of its formatting.
//
// The control runs the cell's opening as TestCephMonServiceMapLifecycleIntegration
// does: holder A registered and read on the watch, the watch's MON stopped
// and the same watch registered on another MON. It then stops the MGRs'
// ticks, which send their reports and beacons, while they keep serving
// clients, and lets the MONs keep the silent MGRs, so no report carries
// a newer ServiceMap to a MON, and starts holder B. B registers with the
// active MGR, but no MON publishes it. The cell's recovery read, a newer map
// holding A and B, therefore fails, at the control's own 45-second bound
// instead of the cell's 6 minutes. The
// control requires that failure, takes the cell's report through the same
// code as a failed lifecycle read (serviceLifecycleCell.collect) and requires
// that the report holds:
//
//   - the Go watch registered on the MON it moved to, no terminal state, the
//     client's global ID, and the cursor at the last epoch the watch
//     delivered;
//   - holders A and B each observed alive, A listed with its own GID and B
//     absent in the MGR's received map (`service dump`), and that map
//     sampled; B in the active MGR's pending map (`service status`) before
//     the read and after the report;
//   - an available MgrMap with an owned active MGR, and the quorum without
//     the stopped MON;
//   - each MON's ServiceMap read bound to that MON: the stopped MON's read
//     unavailable or unattributed, each other MON's attributed, at the
//     watch's cursor epoch, holding A and not B; the Go client's session on
//     the MON its watch is registered on;
//   - every MON and MGR log window, read and not truncated, from before the
//     stop through the failed read: the stopped MON's shutdown, an election,
//     and the "pgmap v<N>" cluster-log entry the active MGR writes with each
//     report, in its own window and as the running MONs logged it, up to
//     the freeze and none after it;
//   - no client key, key-like or hex-dumped material in the report or in the
//     retained receipt.
//
// The control is a check of the report, not a reproduction or explanation of
// any lifecycle failure, and it changes nothing in the lifecycle cell's
// assertions or bounds. The stopped MON is then started and the full
// quorum restored; the MGRs are restarted, since a tick already scheduled an
// hour ahead stays scheduled, until both are back in an available MgrMap;
// and the options are unset and read back. It runs only when exclusively
// selected.
//
// It starts with Reef: the MonClient of Quincy has no mon_client_target_rank,
// so no native ServiceMap read there can be attributed to one MON.
//
//ceph:cluster since=18
//scenario:covers CLIENT to MON/MGR
func TestCephMonServiceMapLifecycleFailureReportIntegration(t *testing.T) {
	if selected := flag.Lookup("test.run"); selected == nil || selected.Value.String() != serviceMapFailureReportSelector {
		t.Skip("failure-report control requires its exclusive selector " + serviceMapFailureReportSelector)
	}
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("failure-report control requires the disposable fixture")
	}
	encodedKey, err := os.ReadFile(os.Getenv("CEPH_MSGR_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	initial := c.Snapshot()
	watch, err := c.WatchServiceMap(ctx, control.ServiceMapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(watch)
	cell := &serviceLifecycleCell{client: c, watch: watch, control: controlDir, since: time.Now()}

	tokenA := serviceLifecycleToken(t)
	tokenB := serviceLifecycleToken(t)
	for _, token := range []string{tokenA, tokenB} {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
			defer stop()
			r, err := observeNativeServiceHolder(cleanup, controlDir, token, "cleanup")
			if err != nil {
				t.Error("native holder cleanup", err)
				return
			}
			if r.Holder != nil && r.Holder.Alive && !r.Killed {
				t.Error("native holder survived cleanup")
			}
			t.Logf("holder cleanup state=%s killed=%t restored=%v", r.State, r.Killed, r.Restored != nil && *r.Restored)
		})
	}
	_, readyA := startServiceLifecycleHolder(t, ctx, controlDir, tokenA, cell)
	nativeA := waitServiceHolder(t, ctx, controlDir, tokenA, "registered A", func(r nativeServiceHolderReceipt) bool {
		return serviceHolderPresent(r, readyA) && r.Holder != nil && r.Holder.Alive
	})
	first := cell.read(t, ctx, "failed-registration", tokenA, func(m control.ServiceMap) bool {
		return serviceLifecyclePresent(m, nativeA, readyA)
	})
	client.Of(c).Mu.Lock()
	old := control.WatchOf(watch).Source
	client.Of(c).Mu.Unlock()
	if old == nil || old.Err() != nil {
		t.Fatal("watch has no live registered MON source")
	}
	_, role, err := testcluster.SplitPeer(old.RemoteAddr().String())
	name := strings.TrimPrefix(role, "mon.")
	if err != nil || !slices.Contains([]string{"a", "b", "c"}, name) {
		t.Fatal("watch source is not an owned MON", role, err)
	}

	// Each restoration step is owned before its request is sent: an
	// uncertain request still needs it.
	stopped, frozen := false, false
	var freeze serviceMapReportFreeze
	var managers []string
	// The stopped MON is started first, before a restarted MGR container
	// could take its address. The MGRs are then restarted, since a tick
	// already scheduled an hour ahead stays scheduled, and the options are
	// unset last, on the restarted processes too.
	defer func() {
		restore, stop := context.WithTimeout(context.Background(), 6*time.Minute)
		defer stop()
		if stopped {
			if err := testcluster.ControlDaemon(restore, controlDir, "start", "mon", name); err != nil {
				t.Error("restore stopped watch MON", err)
			} else if err := restoredServiceQuorum(restore, controlDir, initial); err != nil {
				t.Error("restore full native quorum", err)
			}
		}
		if frozen {
			if err := serviceFailureReportRestartManagers(restore, c, controlDir, managers); err != nil {
				t.Error("restore the MGRs", err)
			}
			token := serviceLifecycleToken(t)
			if err := testcluster.RequestControl(restore, controlDir, "service-map-report-freeze", "service-map-report-freeze-completed", token, "off"); err != nil {
				t.Error("unset the report freeze", err)
			} else if r, err := readServiceMapReportFreeze(controlDir, token); err != nil {
				t.Error(err)
			} else {
				t.Logf("report freeze off: %s", r)
				if err := r.unset(freeze, name); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	cell.since = time.Now().Add(-serviceLifecycleLogLead)
	stopped = true
	stopStarted := time.Now()
	if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mon", name); err != nil {
		t.Fatal("stop watch's MON", err)
	}
	stopEnded := time.Now()
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("stopped MON connection did not end", ctx.Err())
	}
	if err := waitServiceLifecycleSource(ctx, c, watch, old); err != nil {
		t.Fatal(err)
	}
	client.Of(c).Mu.Lock()
	current := control.WatchOf(watch).Source
	client.Of(c).Mu.Unlock()
	_, currentRole, err := testcluster.SplitPeer(current.RemoteAddr().String())
	if err != nil || currentRole == role {
		t.Fatal("watch did not move to another owned MON", currentRole, err)
	}
	heldA, err := observeNativeServiceHolder(ctx, controlDir, tokenA, "observe")
	if err != nil || !serviceHolderPresent(heldA, readyA) || heldA.Holder == nil || !heldA.Holder.Alive {
		t.Fatal("A was not held across connected-MON recovery", err)
	}

	frozen = true
	freezeToken := serviceLifecycleToken(t)
	if err := testcluster.RequestControl(ctx, controlDir, "service-map-report-freeze", "service-map-report-freeze-completed", freezeToken, "on"); err != nil {
		t.Fatal("freeze the MGR reports", err)
	}
	freeze, err = readServiceMapReportFreeze(controlDir, freezeToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("report freeze on: %s", freeze)
	// A freeze refused for the uptime of the host changed no daemon.
	frozen = len(freeze.Daemons) != 0
	managers = freeze.managers()
	settle, err := freeze.applied(name)
	if err != nil {
		t.Fatal(err)
	}
	// A tick scheduled with the former period may still send one report.
	select {
	case <-time.After(settle):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	frozenAt := time.Now()
	startB, readyB := startServiceLifecycleHolder(t, ctx, controlDir, tokenB, cell)
	// B's registration itself, not only its start receipt: the active MGR
	// holds B in its pending ServiceMap before the read begins.
	pendingB, err := serviceFailureReportPending(ctx, t, controlDir, startB.Daemon, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("B registered at the active MGR: %s", pendingB)
	want := func(m control.ServiceMap) bool {
		return m.Epoch > first.Epoch && serviceLifecyclePresent(m, heldA, readyA) && serviceLifecycleListed(m, startB.Service, startB.Daemon, readyB.GID)
	}
	read, stopRead := context.WithTimeout(ctx, 45*time.Second)
	m, samples, err := cell.cursor.read(func() (control.ServiceMap, error) { return watch.Next(read) }, want)
	stopRead()
	if err == nil {
		t.Fatalf("the watch read e%d holding A and B while the MGRs' MON messages were dropped; the control did not fail", m.Epoch)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the failing read ended with %v, not its bound", err)
	}
	report := cell.collect(t, "failed-recovery", tokenB, *samples, want)
	// The text a failed lifecycle read would print.
	t.Logf("ServiceMap lifecycle watch: %v; %s", err, report)
	summary, err := serviceFailureReportHeld(report, serviceFailureReportWant{
		Stopped: name, Watch: strings.TrimPrefix(currentRole, "mon."), Members: initial.Monitor.Members, GlobalID: initial.GlobalID,
		Cursor: samples.Watch, HolderA: nativeA.Daemon, HolderB: startB.Daemon, ReadyA: readyA, Managers: managers,
		StopStarted: stopStarted, StopEnded: stopEnded, Frozen: frozenAt, Failed: samples.Ended,
	})
	t.Logf("failure report control: %s", summary)
	if err != nil {
		t.Fatal(err)
	}
	// B was still registered at the active MGR when the report was taken:
	// the read failed on an unpublished registration, not a lost one.
	if pendingB, err = serviceFailureReportPending(ctx, t, controlDir, startB.Daemon, 0); err != nil {
		t.Fatal(err)
	}
	t.Logf("B still registered at the active MGR after the report: %s", pendingB)
	receipt, err := os.ReadFile(filepath.Join(controlDir, "service-map-lifecycle-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := serviceFailureReportSecretFree(strings.TrimSpace(string(encodedKey)), report.String(), string(receipt)); err != nil {
		t.Fatal(err)
	}
}

// serviceLifecycleListed reports a map entry of daemon with gid, from the Go
// map alone.
func serviceLifecycleListed(m control.ServiceMap, service, daemon string, gid uint64) bool {
	d, found := m.Services[service].Daemons[daemon]
	return found && d.GID == gid && d.StartEpoch > 0 && d.StartEpoch <= m.Epoch
}

// serviceMapReportFreeze is the fixture's serviceMapFreezeReceiptV1.
type serviceMapReportFreeze struct {
	Token   string                         `json:"token"`
	Action  string                         `json:"action"`
	Daemons []serviceMapReportFreezeDaemon `json:"daemons"`
	Pending *serviceMapReportFreezePending `json:"pending"`
	Error   string                         `json:"error"`
}

// serviceMapReportFreezePending is the fixture's serviceMapFreezePending.
type serviceMapReportFreezePending struct {
	Daemons  []string                 `json:"daemons"`
	Error    string                   `json:"error"`
	Interval serviceLifecycleInterval `json:"interval"`
}

func (p serviceMapReportFreezePending) String() string {
	if p.Error != "" {
		return fmt.Sprintf("pending ServiceMap unread (%s) [%s]", p.Error, p.Interval)
	}
	return fmt.Sprintf("pending ServiceMap ceph-msgr daemons %v [%s]", p.Daemons, p.Interval)
}

// pendingHolds requires a read pending ServiceMap that names daemon.
func (r serviceMapReportFreeze) pendingHolds(daemon string) error {
	switch {
	case r.Action != "pending" || r.Pending == nil:
		return fmt.Errorf("report freeze receipt is not a pending read: %s", r)
	case r.Pending.Error != "" || r.Pending.Interval.Ended.Before(r.Pending.Interval.Started) || r.Pending.Interval.Started.IsZero():
		return fmt.Errorf("the active MGR's %s", r.Pending)
	case !slices.Contains(r.Pending.Daemons, daemon):
		return fmt.Errorf("the active MGR's %s does not name %s", r.Pending, daemon)
	}
	return nil
}

// serviceMapReportFreezeDaemon is the fixture's serviceMapFreezeDaemon.
type serviceMapReportFreezeDaemon struct {
	Daemon   string                   `json:"daemon"`
	Option   string                   `json:"option"`
	Before   string                   `json:"before"`
	Set      string                   `json:"set"`
	Readback string                   `json:"readback"`
	Error    string                   `json:"error"`
	Interval serviceLifecycleInterval `json:"interval"`
}

func (r serviceMapReportFreeze) String() string {
	parts := make([]string, len(r.Daemons))
	for i, d := range r.Daemons {
		parts[i] = fmt.Sprintf("%s %s %q -> %s read back %q [%s]", d.Daemon, d.Option, d.Before, d.Set, d.Readback, d.Interval)
		if d.Error != "" {
			parts[i] += " error " + d.Error
		}
	}
	s := r.Action + ": " + strings.Join(parts, ", ")
	if r.Pending != nil {
		s += r.Pending.String()
	}
	if r.Error != "" {
		s += "; error " + r.Error
	}
	return s
}

func (r serviceMapReportFreeze) managers() []string {
	var names []string
	for _, d := range r.Daemons {
		if name, ok := strings.CutPrefix(d.Daemon, "mgr."); ok {
			names = append(names, name)
		}
	}
	return names
}

// applied requires the freeze on every MGR and on every MON but the stopped
// one, and returns how long a tick scheduled with the former MGR period may
// still be pending.
func (r serviceMapReportFreeze) applied(stopped string) (time.Duration, error) {
	if r.Error != "" || len(r.managers()) == 0 {
		return 0, fmt.Errorf("report freeze not applied: %s", r)
	}
	var settle time.Duration
	for _, d := range r.Daemons {
		if d.Daemon == "mon."+stopped {
			continue
		}
		want := "180"
		if strings.HasPrefix(d.Daemon, "mgr.") {
			want = "3600"
			before, err := strconv.Atoi(strings.TrimSuffix(d.Before, "s"))
			if err != nil || before <= 0 || before > 10 {
				return 0, fmt.Errorf("report freeze: %s had mgr_tick_period %q: %s", d.Daemon, d.Before, r)
			}
			settle = max(settle, time.Duration(before)*time.Second+time.Second)
		}
		if d.Error != "" || d.Readback != want {
			return 0, fmt.Errorf("report freeze not applied on %s: %s", d.Daemon, r)
		}
	}
	return settle, nil
}

// unset requires every daemon the freeze changed to read its former value
// back.
func (r serviceMapReportFreeze) unset(on serviceMapReportFreeze, stopped string) error {
	for _, d := range on.Daemons {
		if d.Daemon == "mon."+stopped || d.Error != "" {
			continue
		}
		i := slices.IndexFunc(r.Daemons, func(o serviceMapReportFreezeDaemon) bool {
			return o.Daemon == d.Daemon && o.Option == d.Option
		})
		if i < 0 || r.Daemons[i].Error != "" || r.Daemons[i].Readback != d.Before {
			return fmt.Errorf("report freeze not unset on %s (former %q): %s", d.Daemon, d.Before, r)
		}
	}
	return nil
}

func readServiceMapReportFreeze(controlDir, token string) (serviceMapReportFreeze, error) {
	var r serviceMapReportFreeze
	data, err := os.ReadFile(filepath.Join(controlDir, "service-map-report-freeze.json"))
	if err == nil && len(data) > 64<<10 {
		err = fmt.Errorf("receipt of %d bytes", len(data))
	}
	if err == nil {
		err = json.Unmarshal(data, &r)
	}
	if err == nil && r.Token != token {
		err = errors.New("report freeze receipt belongs to another request")
	}
	return r, err
}

// serviceFailureReportPending reads the active MGR's pending ServiceMap
// until it names daemon, for at most within; once when within is 0.
func serviceFailureReportPending(ctx context.Context, t *testing.T, controlDir, daemon string, within time.Duration) (serviceMapReportFreezePending, error) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		token := serviceLifecycleToken(t)
		var p serviceMapReportFreezePending
		err := testcluster.RequestControl(ctx, controlDir, "service-map-report-freeze", "service-map-report-freeze-completed", token, "pending")
		if err == nil {
			var r serviceMapReportFreeze
			if r, err = readServiceMapReportFreeze(controlDir, token); err == nil {
				err = r.pendingHolds(daemon)
				if r.Pending != nil {
					p = *r.Pending
				}
			}
		}
		if err == nil || !time.Now().Before(deadline) {
			return p, err
		}
		select {
		case <-ctx.Done():
			return p, fmt.Errorf("%w (last pending read: %v)", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}

// serviceFailureReportRestartManagers stops and starts every MGR, then
// waits for a MgrMap with an available active MGR and all of them in it.
func serviceFailureReportRestartManagers(ctx context.Context, c *control.Client, controlDir string, managers []string) error {
	if len(managers) == 0 {
		return errors.New("no MGR to restart")
	}
	var errs []error
	for _, name := range managers {
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", name); err != nil {
			errs = append(errs, fmt.Errorf("stop mgr.%s: %w", name, err))
		}
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", name); err != nil {
			errs = append(errs, fmt.Errorf("start mgr.%s: %w", name, err))
		}
	}
	if len(errs) != 0 {
		return errors.Join(errs...)
	}
	for {
		result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"mgr dump","format":"json"}`)})
		if err == nil {
			var state struct {
				Available  bool   `json:"available"`
				ActiveName string `json:"active_name"`
				ActiveGID  uint64 `json:"active_gid"`
				Standbys   []struct {
					Name string `json:"name"`
				} `json:"standbys"`
			}
			if json.Unmarshal(result.Data, &state) == nil && state.Available && state.ActiveGID != 0 {
				present := []string{state.ActiveName}
				for _, s := range state.Standbys {
					present = append(present, s.Name)
				}
				if !slices.ContainsFunc(managers, func(name string) bool { return !slices.Contains(present, name) }) {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("MGRs did not return to an available MgrMap: %w (last read %v)", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}

// serviceFailureReportWant is what the control knows independently of the
// report.
type serviceFailureReportWant struct {
	Stopped, Watch   string
	Members          []control.MonitorMember
	GlobalID         uint64
	Cursor           uint32
	HolderA, HolderB string
	// ReadyA is A's readiness report: the GID its listing must carry.
	ReadyA   nativeServiceHolderReady
	Managers []string
	// StopStarted and StopEnded bound the MON stop request, Frozen is when
	// no tick scheduled before the freeze can still be pending, Failed when
	// the read ended.
	StopStarted, StopEnded, Frozen, Failed time.Time
}

// Lines of the pinned daemons at their default debug levels: the signal
// handler's "*** Got Signal Terminated ***" of a stopped MON
// (ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc handle_signal), an election
// (Elector and the new leader's cluster log), the cluster-log line a MGR
// writes with each report it sends (src/mgr/DaemonServer.cc send_report,
// "pgmap v<N>: ..."), and the MGRs' ticket request failures and refusals.
var (
	serviceFailureMONStop   = regexp.MustCompile(`(?i)\*\*\* got signal terminated \*\*\*`)
	serviceFailureElection  = regexp.MustCompile(`calling (?:monitor|new) election|is new leader, mons`)
	serviceFailureReport    = regexp.MustCompile(`pgmap v\d+`)
	serviceFailureTicket    = regexp.MustCompile(`could not verify service_ticket reply|verify_authorizer could not get|rotating keys expired`)
	serviceFailureAnyLine   = regexp.MustCompile(`.`)
	serviceFailureLogStamp  = regexp.MustCompile(`^(?:\S+ )?(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+[+-]\d{4}) `)
	serviceFailureKeyLike   = regexp.MustCompile(`[A-Za-z0-9+/]{38,}={1,2}`)
	serviceFailureHexDump   = regexp.MustCompile(`(?i)\b[0-9a-f]{8}\s+(?:[0-9a-f]{2}\s+){7}[0-9a-f]{2}\b`)
	serviceFailureLogLayout = "2006-01-02T15:04:05.999999999-0700"
)

// serviceFailureMatches returns the stamps of the lines of a window that
// match pattern.
func serviceFailureMatches(lines []string, pattern *regexp.Regexp) []time.Time {
	var stamps []time.Time
	var last time.Time
	for _, line := range lines {
		if stamp := serviceFailureLogStamp.FindStringSubmatch(line); stamp != nil {
			if at, err := time.Parse(serviceFailureLogLayout, stamp[1]); err == nil {
				last = at
			}
		}
		if pattern.MatchString(line) {
			stamps = append(stamps, last)
		}
	}
	return stamps
}

func serviceFailureAnyWithin(stamps []time.Time, from, to time.Time) bool {
	return slices.ContainsFunc(stamps, func(at time.Time) bool { return !at.Before(from) && !at.After(to) })
}

// serviceFailureReportHeld checks a failure report against what the control
// knows. summary counts what the log windows hold, for the test log.
func serviceFailureReportHeld(r serviceLifecycleReport, w serviceFailureReportWant) (summary string, err error) {
	var problems []string
	problem := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	g := r.Go
	if g.Source != "mon."+w.Watch || g.Observed != "mon."+w.Watch || g.ClientMON == "none" || !g.Ready || !g.SlotHeld || g.Terminal != nil || g.AuthErr != nil ||
		g.GlobalID != w.GlobalID || g.MgrEpoch == 0 {
		problem("Go state is not the watch registered on mon.%s with global ID %d: %s", w.Watch, w.GlobalID, g)
	}
	s := r.Samples
	if s.Watch != w.Cursor || s.Ended.IsZero() {
		problem("samples do not carry the cursor at e%d: %s", w.Cursor, s)
	}
	if s.MONErr != nil || s.MON == 0 || s.MONHolds {
		problem("the later fresh MON session sample is not a read without the wanted state: %s", s)
	}
	if s.MGRErr != nil || s.MGR == 0 {
		problem("the MGR's received ServiceMap was not sampled: %s", s)
	}
	// The MGR's received map is the one the MONs published: A listed with
	// its own GID, B registered after the freeze and readably absent.
	holders := []struct {
		name, daemon, listed string
		held                 func(nativeServiceHolderReceipt) bool
	}{
		{"holder A", w.HolderA, "listed with GID " + strconv.FormatUint(w.ReadyA.GID, 10), func(r nativeServiceHolderReceipt) bool { return serviceHolderPresent(r, w.ReadyA) }},
		{"holder B", w.HolderB, "readably absent", serviceHolderAbsent},
	}
	if len(r.Holders) != len(holders) {
		problem("the report holds %d holder observations, not A and B", len(r.Holders))
	}
	for i, h := range r.Holders[:min(len(r.Holders), len(holders))] {
		want := holders[i]
		if h.Name != want.name || h.Err != nil || h.Receipt.Daemon != want.daemon || h.Receipt.Holder == nil || !h.Receipt.Holder.Alive || !want.held(h.Receipt) {
			problem("%s is not observed alive as %s and %s in the MGR's received map: %s", want.name, want.daemon, want.listed, h)
		}
	}
	if r.NativeUnread != "" {
		problem("native state: %s", r.NativeUnread)
		return "", errors.New(strings.Join(problems, "; "))
	}
	n := r.Native
	if n.Label != "failed-recovery" || n.Since.IsZero() || n.Since.After(w.StopStarted) {
		problem("native receipt %q starts its window at %s, not before the stop at %s", n.Label, n.Since, w.StopStarted)
	}
	if n.MgrMap.Error != "" || n.MgrMap.Epoch == 0 || !n.MgrMap.Available || n.MgrMap.ActiveGID == 0 || !slices.Contains(w.Managers, n.MgrMap.ActiveName) {
		problem("MgrMap is not an available map with an owned active MGR: e%d active %q gid %d available=%t %q",
			n.MgrMap.Epoch, n.MgrMap.ActiveName, n.MgrMap.ActiveGID, n.MgrMap.Available, n.MgrMap.Error)
	}
	if n.Quorum.Error != "" || len(n.Quorum.Quorum) != len(w.Members)-1 || slices.Contains(n.Quorum.Quorum, w.Stopped) || n.Quorum.Leader == w.Stopped || n.Quorum.Leader == "" {
		problem("quorum is not the MONs without mon.%s: %v leader %q %q", w.Stopped, n.Quorum.Quorum, n.Quorum.Leader, n.Quorum.Error)
	}
	reads := []serviceLifecycleInterval{n.MgrMap.Interval, n.Quorum.Interval}
	seen := map[string]bool{}
	for _, m := range n.Monitors {
		seen[m.Name] = true
		sm := m.ServiceMap
		if sm.Interval == nil {
			problem("mon.%s ServiceMap read has no interval", m.Name)
		} else {
			reads = append(reads, *sm.Interval)
		}
		if m.Name == w.Stopped {
			if (sm.Source != "unavailable" && sm.Source != "unattributed") || sm.Reason == "" {
				problem("the stopped mon.%s ServiceMap read is %s (%s), not unavailable or unattributed", m.Name, sm.Source, sm.Reason)
			}
			continue
		}
		reads = append(reads, m.StateInterval, m.SessionsInterval)
		holders := make([]string, len(sm.Holders))
		for i, h := range sm.Holders {
			holders[i] = h.Daemon
		}
		if sm.Source != "attributed" || m.Binding.Rank == nil || m.Binding.Error != "" || sm.ServiceMapEpoch != w.Cursor || !slices.Contains(holders, w.HolderA) || slices.Contains(holders, w.HolderB) {
			problem("mon.%s ServiceMap is %s (%s) e%d %v, not attributed at the cursor e%d with A and without B", m.Name, sm.Source, sm.Reason, sm.ServiceMapEpoch, holders, w.Cursor)
		}
		if m.StateError != "" || m.SessionsError != "" {
			problem("mon.%s state or sessions unread: %q %q", m.Name, m.StateError, m.SessionsError)
		}
		if m.Name == w.Watch {
			client := false
			for _, session := range m.Sessions {
				client = client || session.GlobalID == w.GlobalID && session.Open
			}
			if !client {
				problem("mon.%s holds no open session of the client's global ID %d", m.Name, w.GlobalID)
			}
		}
	}
	for _, member := range w.Members {
		if !seen[member.Name] {
			problem("no observation of mon.%s", member.Name)
		}
	}
	var last time.Time
	for _, i := range reads {
		if i.Started.Before(w.Failed) || i.Ended.Before(i.Started) {
			problem("a native read [%s] does not follow the failed read ending %s", i, w.Failed.UTC().Format(time.RFC3339Nano))
		}
		if i.Ended.After(last) {
			last = i.Ended
		}
	}
	if n.LogsUntil.Before(last) || n.LogsUntil.Before(w.Failed) {
		problem("log windows end at %s, before the last read %s or the failure %s", n.LogsUntil, last, w.Failed)
	}

	// A truncated window stays in the receipt as a diagnostic but is not
	// complete evidence: its omitted tail could hold a later report.
	windows := map[string][]string{}
	for _, l := range n.Logs {
		if l.Error != "" {
			problem("%s log window unread: %s", l.Daemon, l.Error)
		}
		if l.Truncated {
			problem("%s log window truncated", l.Daemon)
		}
		windows[l.Daemon] = l.Lines
	}
	daemons := []string{}
	for _, member := range w.Members {
		daemons = append(daemons, "mon."+member.Name)
	}
	for _, name := range w.Managers {
		daemons = append(daemons, "mgr."+name)
	}
	var counts []string
	var elections, reports, received, ticket, stamped []time.Time
	for _, daemon := range daemons {
		lines, ok := windows[daemon]
		if !ok {
			problem("no log window of %s", daemon)
			continue
		}
		e, rep, tk := serviceFailureMatches(lines, serviceFailureElection), serviceFailureMatches(lines, serviceFailureReport), serviceFailureMatches(lines, serviceFailureTicket)
		elections, ticket = append(elections, e...), append(ticket, tk...)
		switch {
		case strings.HasPrefix(daemon, "mgr."):
			reports = append(reports, rep...)
		case daemon != "mon."+w.Stopped:
			received = append(received, rep...)
		}
		stamped = append(stamped, serviceFailureMatches(lines, serviceFailureAnyLine)...)
		counts = append(counts, fmt.Sprintf("%s lines=%d elections=%d reports=%d ticket=%d", daemon, len(lines), len(e), len(rep), len(tk)))
		if daemon == "mon."+w.Stopped && !serviceFailureAnyWithin(serviceFailureMatches(lines, serviceFailureMONStop), w.StopStarted.Add(-2*time.Second), w.StopEnded.Add(2*time.Second)) {
			problem("the %s window has no shutdown line within its stop", daemon)
		}
	}
	if !serviceFailureAnyWithin(elections, w.StopStarted, w.Failed) {
		problem("no MON window holds an election after the stop")
	}
	if !serviceFailureAnyWithin(stamped, n.Since, w.StopStarted) {
		problem("no log window holds a line before the stop")
	}
	if !serviceFailureAnyWithin(reports, n.Since, w.Frozen) {
		problem("the MGR windows hold no report sent before the freeze at %s", w.Frozen.UTC().Format(time.RFC3339Nano))
	}
	if serviceFailureAnyWithin(reports, w.Frozen, n.LogsUntil) {
		problem("the MGR windows hold a report sent after the freeze at %s", w.Frozen.UTC().Format(time.RFC3339Nano))
	}
	// The running MONs log the MGR's cluster-log entry of each report; it
	// is stamped with the MGR's send time.
	if !serviceFailureAnyWithin(received, n.Since, w.Frozen) || serviceFailureAnyWithin(received, w.Frozen, n.LogsUntil) {
		problem("the running MONs' windows do not hold the MGR's report entries up to the freeze at %s and none after it", w.Frozen.UTC().Format(time.RFC3339Nano))
	}
	summary = fmt.Sprintf("%s; ticket lines in all windows=%d", strings.Join(counts, "; "), len(ticket))
	if len(problems) != 0 {
		return summary, errors.New("failure report: " + strings.Join(problems, "; "))
	}
	return summary, nil
}

// serviceFailureReportSecretFree refuses the client key, a key-like token
// and hex dumps. A key-like token is padded base64 of 40 or more characters
// with upper- and lower-case letters and digits: an encoded CephX key (28
// bytes for AES, 44 for AES256K) always ends in padding, while a hexadecimal
// hash, a version or a path does not.
func serviceFailureReportSecretFree(key string, texts ...string) error {
	for _, text := range texts {
		if key != "" && strings.Contains(text, key) {
			return errors.New("the failure report holds the client key")
		}
		for _, token := range serviceFailureKeyLike.FindAllString(text, -1) {
			if strings.ContainsAny(token, "ABCDEFGHIJKLMNOPQRSTUVWXYZ") && strings.ContainsAny(token, "abcdefghijklmnopqrstuvwxyz") && strings.ContainsAny(token, "0123456789") {
				return fmt.Errorf("the failure report holds key-like material (%d characters)", len(token))
			}
		}
		if serviceFailureHexDump.MatchString(text) {
			return errors.New("the failure report holds a hex dump")
		}
	}
	return nil
}

func TestServiceFailureReportVerdict(t *testing.T) {
	at := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)
	sec := func(s float64) time.Time { return at.Add(time.Duration(s * float64(time.Second))) }
	stamp := func(s float64) string { return sec(s).Format("2006-01-02T15:04:05.000-0700") }
	interval := func(from, to float64) serviceLifecycleInterval {
		return serviceLifecycleInterval{Started: sec(from), Ended: sec(to)}
	}
	w := serviceFailureReportWant{Stopped: "a", Watch: "b", Members: []control.MonitorMember{{Name: "a"}, {Name: "b"}, {Name: "c"}}, GlobalID: 4410,
		Cursor: 7, HolderA: "holder-a", HolderB: "holder-b", Managers: []string{"x", "y"},
		StopStarted: sec(30), StopEnded: sec(31), Frozen: sec(50), Failed: sec(100),
		ReadyA: nativeServiceHolderReady{PID: 101, GID: 4501, LifetimeSeconds: 900}}
	holder := func(name, daemon string, gid uint64) serviceLifecycleHolder {
		code, epoch, count, role := int32(0), uint32(7), 1, "holder"
		h := serviceLifecycleHolder{Name: name, Receipt: nativeServiceHolderReceipt{
			Phase: "observe", Daemon: daemon, Service: "ceph-msgr", State: "alive",
			Holder: &nativeServiceHolderProcess{Started: true, Ready: true, Alive: true},
			View:   &nativeServiceHolderView{Code: &code, Epoch: &epoch, ServiceDaemon: &count},
		}}
		if gid != 0 {
			h.Receipt.GIDMatchesHolder, h.Receipt.View.Present = true, true
			h.Receipt.View.Entry = &nativeServiceHolderEntry{GID: &gid, Role: &role, Daemon: &daemon}
		}
		return h
	}
	valid := func() serviceLifecycleReport {
		r := serviceLifecycleReport{
			Go:      serviceLifecycleGoState{Source: "mon.b", Observed: "mon.b", ClientMON: "mon.b", Ready: true, SlotHeld: true, GlobalID: 4410, MgrEpoch: 9},
			Holders: []serviceLifecycleHolder{holder("holder A", "holder-a", 4501), holder("holder B", "holder-b", 0)},
			Samples: serviceLifecycleSamples{Watch: 7, Ended: sec(100), MON: 7, MONStart: sec(101), MONEnd: sec(116), MGR: 7, MGRAt: sec(117)},
		}
		n := &r.Native
		n.Label, n.Since, n.Until, n.LogsUntil = "failed-recovery", sec(0), sec(120), sec(130)
		n.MgrMap.Epoch, n.MgrMap.Interval = 9, interval(120, 121)
		n.MgrMap.ActiveName, n.MgrMap.ActiveGID, n.MgrMap.Available = "x", 4120, true
		n.Quorum.Quorum, n.Quorum.Leader, n.Quorum.Interval = []string{"b", "c"}, "b", interval(121, 122)
		rank := 1
		for _, name := range []string{"a", "b", "c"} {
			var m struct {
				Name    string `json:"name"`
				Binding struct {
					MonmapEpoch uint32 `json:"monmap_epoch"`
					Rank        *int   `json:"rank"`
					Error       string `json:"error"`
				} `json:"service_map_binding"`
				ServiceMap struct {
					Source          string `json:"source"`
					Reason          string `json:"reason"`
					ServiceMapEpoch uint32 `json:"service_map_epoch"`
					Holders         []struct {
						Daemon string `json:"daemon"`
					} `json:"holders"`
					Interval *serviceLifecycleInterval `json:"interval"`
				} `json:"service_map"`
				State         string                   `json:"state"`
				StateError    string                   `json:"state_error"`
				StateInterval serviceLifecycleInterval `json:"state_interval"`
				Sessions      []struct {
					Name     string `json:"name"`
					GlobalID uint64 `json:"global_id"`
					Open     bool   `json:"open"`
				} `json:"sessions"`
				SessionsError    string                   `json:"sessions_error"`
				SessionsInterval serviceLifecycleInterval `json:"sessions_interval"`
			}
			m.Name = name
			read := interval(122, 123)
			m.ServiceMap.Interval = &read
			m.StateInterval, m.SessionsInterval = interval(123, 124), interval(124, 125)
			if name == "a" {
				m.ServiceMap.Source, m.ServiceMap.Reason = "unavailable", "code -110: timed out"
				m.StateError, m.SessionsError = "admin socket: stopped", "admin socket: stopped"
			} else {
				m.Binding.Rank, m.Binding.MonmapEpoch = &rank, 3
				m.ServiceMap.Source, m.ServiceMap.ServiceMapEpoch = "attributed", 7
				m.ServiceMap.Holders = append(m.ServiceMap.Holders, struct {
					Daemon string `json:"daemon"`
				}{"holder-a"})
				m.Sessions = append(m.Sessions, struct {
					Name     string `json:"name"`
					GlobalID uint64 `json:"global_id"`
					Open     bool   `json:"open"`
				}{"client.test", 4410, true})
			}
			n.Monitors = append(n.Monitors, m)
		}
		logs := map[string][]string{
			"mon.a": {stamp(30.5) + " 7f00 -1 mon.a@0(leader) e3 *** Got Signal Terminated ***"},
			"mon.b": {stamp(40) + " 7f00  1 mon.b@1(peon).paxos(paxos active c 1..20) lease_timeout -- calling new election"},
			"mon.c": {stamp(20) + " 7f00  0 log_channel(audit) log [DBG] : from='client.?' cmd=[{\"prefix\": \"status\"}]: dispatch",
				"cluster " + sec(48).Format("2006-01-02T15:04:05.000000-0700") + " mgr.x (mgr.4120) 41 : cluster [DBG] pgmap v41: 0 pgs: ; 0 B data, 0 B used"},
			"mgr.x": {stamp(20) + " 7f00  0 log_channel(cluster) log [DBG] : pgmap v40: 0 pgs: ; 0 B data, 0 B used",
				stamp(48) + " 7f00  0 log_channel(cluster) log [DBG] : pgmap v41: 0 pgs: ; 0 B data, 0 B used",
				stamp(45) + " 7f00  0 cephx_client: could not verify service_ticket reply"},
			"mgr.y": {},
		}
		for _, daemon := range []string{"mon.a", "mon.b", "mon.c", "mgr.x", "mgr.y"} {
			n.Logs = append(n.Logs, struct {
				Daemon    string   `json:"daemon"`
				Lines     []string `json:"lines"`
				Truncated bool     `json:"truncated"`
				Error     string   `json:"error"`
			}{Daemon: daemon, Lines: logs[daemon]})
		}
		return r
	}
	summary, err := serviceFailureReportHeld(valid(), w)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(summary, "mgr.x lines=3 elections=0 reports=2 ticket=1") || !strings.Contains(summary, "ticket lines in all windows=1") {
		t.Errorf("summary %q", summary)
	}
	for name, c := range map[string]struct {
		edit func(*serviceLifecycleReport)
		want string
	}{
		"terminal":         {func(r *serviceLifecycleReport) { r.Go.Terminal = errors.New("closed") }, "Go state"},
		"old MON":          {func(r *serviceLifecycleReport) { r.Go.Source = "mon.a" }, "Go state"},
		"cursor":           {func(r *serviceLifecycleReport) { r.Samples.Watch = 6 }, "cursor at e7"},
		"fresh session":    {func(r *serviceLifecycleReport) { r.Samples.MONErr = errors.New("dial") }, "fresh MON session"},
		"native unread":    {func(r *serviceLifecycleReport) { r.NativeUnread = "native state unread (x)" }, "native state unread"},
		"MgrMap":           {func(r *serviceLifecycleReport) { r.Native.MgrMap.Error = "exit=1" }, "MgrMap is not"},
		"quorum":           {func(r *serviceLifecycleReport) { r.Native.Quorum.Quorum = []string{"a", "b"} }, "quorum"},
		"stopped answered": {func(r *serviceLifecycleReport) { r.Native.Monitors[0].ServiceMap.Source = "attributed" }, "stopped mon.a"},
		"unbound":          {func(r *serviceLifecycleReport) { r.Native.Monitors[1].ServiceMap.Source = "unattributed" }, "mon.b ServiceMap"},
		"other epoch":      {func(r *serviceLifecycleReport) { r.Native.Monitors[2].ServiceMap.ServiceMapEpoch = 8 }, "mon.c ServiceMap"},
		"session":          {func(r *serviceLifecycleReport) { r.Native.Monitors[1].Sessions = nil }, "no open session"},
		"missing MON":      {func(r *serviceLifecycleReport) { r.Native.Monitors = r.Native.Monitors[1:] }, "no observation of mon.a"},
		"read before":      {func(r *serviceLifecycleReport) { r.Native.MgrMap.Interval = interval(90, 91) }, "does not follow"},
		"logs end":         {func(r *serviceLifecycleReport) { r.Native.LogsUntil = sec(124) }, "log windows end"},
		"late window":      {func(r *serviceLifecycleReport) { r.Native.Since = sec(35) }, "not before the stop"},
		"no MGR window": {func(r *serviceLifecycleReport) {
			r.Native.Logs = r.Native.Logs[:3]
		}, "no log window of mgr.x"},
		"no MON receipt":   {func(r *serviceLifecycleReport) { r.Native.Logs[2].Lines = r.Native.Logs[2].Lines[:1] }, "running MONs' windows"},
		"no stop line":     {func(r *serviceLifecycleReport) { r.Native.Logs[0].Lines = nil }, "no shutdown line"},
		"no election":      {func(r *serviceLifecycleReport) { r.Native.Logs[1].Lines = nil }, "no MON window holds an election"},
		"no report before": {func(r *serviceLifecycleReport) { r.Native.Logs[3].Lines = r.Native.Logs[3].Lines[2:] }, "no report sent before"},
		"report after": {func(r *serviceLifecycleReport) {
			r.Native.Logs[4].Lines = []string{stamp(110) + " 7f00  0 log_channel(cluster) log [DBG] : pgmap v42: 0 pgs: ; 0 B data, 0 B used"}
		}, "report sent after the freeze"},
		"window error":       {func(r *serviceLifecycleReport) { r.Native.Logs[4].Error = "container log exceeds its bound" }, "mgr.y log window unread"},
		"window truncated":   {func(r *serviceLifecycleReport) { r.Native.Logs[3].Truncated = true }, "mgr.x log window truncated"},
		"auth refusal":       {func(r *serviceLifecycleReport) { r.Go.AuthErr = errors.New("refused") }, "Go state"},
		"MGR sample unread":  {func(r *serviceLifecycleReport) { r.Samples.MGRErr = errors.New("timed out") }, "MGR's received ServiceMap"},
		"MgrMap unavailable": {func(r *serviceLifecycleReport) { r.Native.MgrMap.Available = false }, "MgrMap is not"},
		"MgrMap foreign":     {func(r *serviceLifecycleReport) { r.Native.MgrMap.ActiveName = "z" }, "MgrMap is not"},
		"binding error":      {func(r *serviceLifecycleReport) { r.Native.Monitors[2].Binding.Error = "monmap moved" }, "mon.c ServiceMap"},
		"holder unread": {func(r *serviceLifecycleReport) {
			r.Holders[0] = serviceLifecycleHolder{Name: "holder A", Err: errors.New("timed out")}
		}, "holder A is not"},
		"no process state": {func(r *serviceLifecycleReport) { r.Holders[1].Receipt.Holder = nil }, "holder B is not"},
		"A exited":         {func(r *serviceLifecycleReport) { r.Holders[0].Receipt.Holder.Alive = false }, "holder A is not"},
		"B exited":         {func(r *serviceLifecycleReport) { r.Holders[1].Receipt.Holder.Alive = false }, "holder B is not"},
		"B published":      {func(r *serviceLifecycleReport) { r.Holders[1] = holder("holder B", "holder-b", 4502) }, "holder B is not"},
		"B MGR unread":     {func(r *serviceLifecycleReport) { r.Holders[1].Receipt.View = &nativeServiceHolderView{} }, "holder B is not"},
		"B other daemon":   {func(r *serviceLifecycleReport) { r.Holders[1].Receipt.Daemon = "holder-a" }, "holder B is not"},
		"A unlisted":       {func(r *serviceLifecycleReport) { r.Holders[0] = holder("holder A", "holder-a", 0) }, "holder A is not"},
		"A other GID":      {func(r *serviceLifecycleReport) { r.Holders[0].Receipt.GIDMatchesHolder = false }, "holder A is not"},
		"no B":             {func(r *serviceLifecycleReport) { r.Holders = r.Holders[:1] }, "1 holder observations"},
		"swapped":          {func(r *serviceLifecycleReport) { r.Holders[0], r.Holders[1] = r.Holders[1], r.Holders[0] }, "holder A is not"},
	} {
		r := valid()
		c.edit(&r)
		if _, err := serviceFailureReportHeld(r, w); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}

func TestServiceFailureReportSecretFree(t *testing.T) {
	// A known key must be caught independently of the padded token heuristic.
	key := "known-unpadded-client-key"
	clean := "2026-12-05T11:00:00.000+0000 7f00  0 ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964) tentacle (stable); /usr/share/ceph/mgr/dashboard/frontend/dist/en-US/Main1234567890abcdefghijk"
	if err := serviceFailureReportSecretFree(key, clean); err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{
		"key " + key,
		"secret AQCdeFGhijKLmnOPqrSTuvWXyz0123456789abcdEFGH==",
		`{"lines":["00000000  01 02 03 04 05 06 07 08  09 0a 0b 0c 0d 0e 0f 10  |................|"]}`,
	} {
		if err := serviceFailureReportSecretFree(key, clean, text); err == nil {
			t.Errorf("%q accepted", text)
		}
	}
}

func TestServiceMapReportFreezeReceipt(t *testing.T) {
	daemon := func(name, option, before, set, readback, err string) serviceMapReportFreezeDaemon {
		return serviceMapReportFreezeDaemon{Daemon: name, Option: option, Before: before, Set: set, Readback: readback, Error: err}
	}
	on := serviceMapReportFreeze{Action: "on", Daemons: []serviceMapReportFreezeDaemon{
		daemon("mon.a", "mon_mgr_beacon_grace", "", "180", "", "admin socket: stopped"),
		daemon("mon.b", "mon_mgr_beacon_grace", "30", "180", "180", ""),
		daemon("mon.c", "mon_mgr_beacon_grace", "30", "180", "180", ""),
		daemon("mgr.x", "mgr_tick_period", "2", "3600", "3600", ""),
		daemon("mgr.y", "mgr_tick_period", "2", "3600", "3600", ""),
	}}
	settle, err := on.applied("a")
	if err != nil || settle != 3*time.Second || !slices.Equal(on.managers(), []string{"x", "y"}) {
		t.Fatalf("settle %s err %v managers %v", settle, err, on.managers())
	}
	if _, err := on.applied("b"); err == nil {
		t.Error("a refused MON other than the stopped one was accepted")
	}
	unapplied := on
	unapplied.Daemons = slices.Clone(on.Daemons)
	unapplied.Daemons[4].Readback = "2"
	if _, err := unapplied.applied("a"); err == nil {
		t.Error("a MGR still ticking was accepted")
	}
	refused := serviceMapReportFreeze{Action: "on", Error: "the MONs' host has been up for 42s"}
	if _, err := refused.applied("a"); err == nil || !strings.Contains(err.Error(), "up for 42s") {
		t.Errorf("a freeze refused for the uptime reads %v", err)
	}
	off := serviceMapReportFreeze{Action: "off", Daemons: []serviceMapReportFreezeDaemon{
		daemon("mon.a", "mon_mgr_beacon_grace", "30", "(unset)", "30", ""),
		daemon("mon.b", "mon_mgr_beacon_grace", "180", "(unset)", "30", ""),
		daemon("mon.c", "mon_mgr_beacon_grace", "180", "(unset)", "30", ""),
		daemon("mgr.x", "mgr_tick_period", "3600", "(unset)", "2", ""),
		daemon("mgr.y", "mgr_tick_period", "3600", "(unset)", "2", ""),
	}}
	if err := off.unset(on, "a"); err != nil {
		t.Fatal(err)
	}
	off.Daemons[2].Readback = "180"
	if err := off.unset(on, "a"); err == nil {
		t.Error("a MON still holding the freeze was accepted")
	}
	read := serviceLifecycleInterval{Started: time.Unix(10, 0), Ended: time.Unix(11, 0)}
	pending := serviceMapReportFreeze{Action: "pending", Pending: &serviceMapReportFreezePending{Daemons: []string{"holder-a", "holder-b"}, Interval: read}}
	if err := pending.pendingHolds("holder-b"); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*serviceMapReportFreeze){
		"not named": func(r *serviceMapReportFreeze) { r.Pending.Daemons = []string{"holder-a"} },
		"unread":    func(r *serviceMapReportFreeze) { r.Pending.Error = "exit=1" },
		"no read":   func(r *serviceMapReportFreeze) { r.Pending.Interval = serviceLifecycleInterval{} },
		"missing":   func(r *serviceMapReportFreeze) { r.Pending = nil },
		"on":        func(r *serviceMapReportFreeze) { r.Action = "on" },
	} {
		r := pending
		p := *pending.Pending
		r.Pending = &p
		edit(&r)
		if err := r.pendingHolds("holder-b"); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
