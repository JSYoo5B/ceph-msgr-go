package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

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
	err := readNativeReceiptFile(filepath.Join(controlDir, "service-map-report-freeze.json"), 64<<10, errors.New("service map receipt exceeds size limit"), &r)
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
