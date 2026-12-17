package control_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// What else a failed read of the ServiceMap lifecycle cell reports, beside
// the later samples of integration_service_map_samples_test.go:
//
//   - the Go side at the failure: the MON the watch is registered on, the MON
//     it last registered on, the client's MON session and its admission, the
//     watch's terminal cause, the client's authentication refusal and the
//     MgrMap the client last received;
//   - the fixture's native observations at about the same time
//     (integration/fixture/service_map_lifecycle_state.go): the MgrMap, the
//     quorum and its leader, the ServiceMap each MON holds read over a handle
//     bound to that MON (an unattributed or unavailable read is reported as
//     such, without a map), the MON each MGR session and the Go client's
//     session is on, each with the interval it was read in, and the MON and
//     MGR log lines from 30 s before the cell stopped a MON (or from the
//     cell's start) through the last of those reads, kept in the public
//     receipt service-map-lifecycle-state.json.
//
// The native observations do not go through the Go client. They are taken
// after the failed read returned, one after another, so, like the samples,
// they say what each source showed and when, and name no cause. The cell
// also records them once its watch recovered, so that a passing run leaves
// the same window to compare with.

// serviceLifecycleLogLead is how long before the MON stop the log window
// starts.
const serviceLifecycleLogLead = 30 * time.Second

// serviceLifecycleCell is the lifecycle cell's one client, watch and cursor.
type serviceLifecycleCell struct {
	client  *control.Client
	watch   *control.ServiceMapStream
	control string
	cursor  serviceLifecycleCursor
	// since is the start of the native log window: the cell's start, then
	// serviceLifecycleLogLead before the MON stop.
	since time.Time
	// holders are the tokens of the holders started so far, in order.
	holders []string
}

// read is the cell's read of its own watch. A failed read is reported with
// the Go state, the native state and the later samples.
func (cell *serviceLifecycleCell) read(t *testing.T, ctx context.Context, label, token string, accept func(control.ServiceMap) bool) control.ServiceMap {
	t.Helper()
	m, samples, err := cell.cursor.read(func() (control.ServiceMap, error) { return cell.watch.Next(ctx) }, accept)
	if err != nil {
		t.Fatalf("ServiceMap lifecycle watch: %v; %s", err, cell.report(t, label, token, *samples, accept))
	}
	return m
}

// report takes the Go state, then the native state, then the holders' states,
// then the samples, and returns them as the failure message's text.
func (cell *serviceLifecycleCell) report(t *testing.T, label, token string, s serviceLifecycleSamples, accept func(control.ServiceMap) bool) string {
	t.Helper()
	return cell.collect(t, label, token, s, accept).String()
}

// serviceLifecycleReport is what a failed read of the cell reports. Native
// is the fixture's receipt when NativeUnread is empty; NativeUnread is the
// text that replaces it otherwise.
type serviceLifecycleReport struct {
	Go           serviceLifecycleGoState
	Native       serviceLifecycleNative
	NativeUnread string
	Holders      []serviceLifecycleHolder
	Samples      serviceLifecycleSamples
}

// serviceLifecycleHolder is one started holder's observation: its receipt,
// or the error that left it unread.
type serviceLifecycleHolder struct {
	Name    string
	Receipt nativeServiceHolderReceipt
	Err     error
}

func (h serviceLifecycleHolder) String() string {
	return serviceLifecycleHolderState(h.Name, h.Receipt, h.Err)
}

func (r serviceLifecycleReport) String() string {
	native := r.NativeUnread
	if native == "" {
		native = r.Native.String()
	}
	holders := make([]string, len(r.Holders))
	for i, h := range r.Holders {
		holders[i] = h.String()
	}
	return fmt.Sprintf("%s; %s; %s; %s", r.Go, native, strings.Join(holders, ", "), r.Samples)
}

// collect takes the observations report formats, in the same order. The
// failure-report control (integration_service_map_failure_report_test.go)
// checks them on a live failing read.
func (cell *serviceLifecycleCell) collect(t *testing.T, label, token string, s serviceLifecycleSamples, accept func(control.ServiceMap) bool) serviceLifecycleReport {
	t.Helper()
	r := serviceLifecycleReport{Go: cell.goState()}
	r.Native, r.NativeUnread = cell.nativeReceipt(t, label)
	r.Holders = cell.holderStates()
	r.Samples = serviceLifecycleObserve(t, cell.control, token, s, 15*time.Second, accept)
	return r
}

// holderStates observes every started holder: whether its process is alive
// or why it exited, and whether the MGR's received map lists it.
func (cell *serviceLifecycleCell) holderStates() []serviceLifecycleHolder {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	states := make([]serviceLifecycleHolder, len(cell.holders))
	for i, token := range cell.holders {
		r, err := observeNativeServiceHolder(ctx, cell.control, token, "observe")
		states[i] = serviceLifecycleHolder{Name: fmt.Sprintf("holder %c", 'A'+i), Receipt: r, Err: err}
	}
	return states
}

func serviceLifecycleHolderState(name string, r nativeServiceHolderReceipt, err error) string {
	switch {
	case err != nil:
		return fmt.Sprintf("%s unread (%v)", name, err)
	case r.Holder == nil:
		return name + " without a process state"
	}
	process := "alive"
	if !r.Holder.Alive {
		process = "not alive"
		if r.Holder.Exited != nil {
			process = "exited (" + r.Holder.Exited.Reason + ")"
		}
	}
	listed := "unread"
	if r.View != nil && r.View.Epoch != nil {
		listed = fmt.Sprintf("listed=%t at MGR epoch %d", r.View.Present, *r.View.Epoch)
	}
	return fmt.Sprintf("%s %s, %s", name, process, listed)
}

// serviceLifecycleGoState is the Go client's view of its watch.
type serviceLifecycleGoState struct {
	At                time.Time
	Source, Observed  string
	ClientMON         string
	Ready, SlotHeld   bool
	Terminal, AuthErr error
	GlobalID          uint64
	MgrEpoch          uint32
	MgrActive         string
}

func (cell *serviceLifecycleCell) goState() serviceLifecycleGoState {
	c, w := cell.client, cell.watch
	client.Of(c).Mu.Lock()
	view := control.WatchOf(w)
	s := serviceLifecycleGoState{
		At:     time.Now(),
		Source: serviceLifecyclePeer(view.Source), Observed: serviceLifecyclePeer(view.Observed),
		ClientMON: serviceLifecyclePeer(client.Of(c).Mon), Ready: client.Of(c).MonReady, SlotHeld: view.SlotHeld,
		Terminal: view.Terminal, AuthErr: client.Of(c).AuthErr,
	}
	client.Of(c).Mu.Unlock()
	snapshot := c.Snapshot()
	s.GlobalID, s.MgrEpoch, s.MgrActive = snapshot.GlobalID, snapshot.Manager.MapEpoch, snapshot.Manager.Name
	return s
}

func serviceLifecyclePeer(s *messenger.Session) string {
	if s == nil {
		return "none"
	}
	name := s.RemoteAddr().String()
	if _, role, err := testcluster.SplitPeer(name); err == nil && role != "" {
		name = role
	}
	if s.Err() != nil {
		return name + " (ended)"
	}
	return name
}

func (s serviceLifecycleGoState) String() string {
	return fmt.Sprintf("Go at %s: watch registered on %s, last registered on %s, client MON %s admitted=%t, slot held=%t, terminal=%v, auth refusal=%v, global_id %d, MgrMap e%d active %q",
		s.At.UTC().Format(time.RFC3339Nano), s.Source, s.Observed, s.ClientMON, s.Ready, s.SlotHeld, s.Terminal, s.AuthErr, s.GlobalID, s.MgrEpoch, s.MgrActive)
}

// serviceLifecycleNative is the part of the fixture's receipt the failure
// message names; the receipt also keeps the log windows.
type serviceLifecycleNative struct {
	Label      string    `json:"label"`
	Since      time.Time `json:"since"`
	Until      time.Time `json:"until"`
	LogsUntil  time.Time `json:"logs_until"`
	ObservedAt time.Time `json:"observed_at"`
	MgrMap     struct {
		Epoch      uint32 `json:"epoch"`
		ActiveName string `json:"active_name"`
		ActiveGID  uint64 `json:"active_gid"`
		Available  bool   `json:"available"`
		Standbys   []struct {
			Name string `json:"name"`
		} `json:"standbys"`
		Error    string                   `json:"error"`
		Interval serviceLifecycleInterval `json:"interval"`
	} `json:"mgr_map"`
	Quorum struct {
		Leader        string                   `json:"leader"`
		Quorum        []string                 `json:"quorum"`
		ElectionEpoch uint64                   `json:"election_epoch"`
		Error         string                   `json:"error"`
		Interval      serviceLifecycleInterval `json:"interval"`
	} `json:"quorum"`
	Monitors []struct {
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
	} `json:"monitors"`
	Logs []struct {
		Daemon    string   `json:"daemon"`
		Lines     []string `json:"lines"`
		Truncated bool     `json:"truncated"`
		Error     string   `json:"error"`
	} `json:"logs"`
}

// serviceLifecycleInterval is when one native read started and ended.
type serviceLifecycleInterval struct {
	Started time.Time `json:"started"`
	Ended   time.Time `json:"ended"`
}

func (i serviceLifecycleInterval) String() string {
	return i.Started.UTC().Format("15:04:05.000") + "-" + i.Ended.UTC().Format("15:04:05.000")
}

func (n serviceLifecycleNative) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "native at %s: ", n.ObservedAt.UTC().Format(time.RFC3339Nano))
	if n.Quorum.Error != "" {
		fmt.Fprintf(&b, "quorum unread (%s)", n.Quorum.Error)
	} else {
		fmt.Fprintf(&b, "quorum %v leader %s election epoch %d", n.Quorum.Quorum, n.Quorum.Leader, n.Quorum.ElectionEpoch)
	}
	fmt.Fprintf(&b, " [%s]", n.Quorum.Interval)
	if n.MgrMap.Error != "" {
		fmt.Fprintf(&b, ", MgrMap unread (%s)", n.MgrMap.Error)
	} else {
		standbys := make([]string, len(n.MgrMap.Standbys))
		for i, s := range n.MgrMap.Standbys {
			standbys[i] = s.Name
		}
		fmt.Fprintf(&b, ", MgrMap e%d active %s (%d) available=%t standbys %v", n.MgrMap.Epoch, n.MgrMap.ActiveName, n.MgrMap.ActiveGID, n.MgrMap.Available, standbys)
	}
	fmt.Fprintf(&b, " [%s]", n.MgrMap.Interval)
	for _, m := range n.Monitors {
		fmt.Fprintf(&b, "; mon.%s", m.Name)
		if m.StateError != "" {
			b.WriteString(" state unread")
		} else {
			fmt.Fprintf(&b, " %s", m.State)
		}
		fmt.Fprintf(&b, " [%s]", m.StateInterval)
		switch sm := m.ServiceMap; {
		case sm.Source == "attributed" && m.Binding.Rank != nil:
			fmt.Fprintf(&b, ", ServiceMap e%d with %d ceph-msgr daemons (rank %d of monmap e%d)", sm.ServiceMapEpoch, len(sm.Holders), *m.Binding.Rank, m.Binding.MonmapEpoch)
		default:
			fmt.Fprintf(&b, ", ServiceMap %s (%s)", sm.Source, sm.Reason)
		}
		if sm := m.ServiceMap; sm.Interval != nil {
			fmt.Fprintf(&b, " [%s]", *sm.Interval)
		}
		if m.SessionsError != "" {
			b.WriteString(", sessions unread")
		} else {
			sessions := make([]string, len(m.Sessions))
			for i, s := range m.Sessions {
				sessions[i] = fmt.Sprintf("%s/%d open=%t", s.Name, s.GlobalID, s.Open)
			}
			fmt.Fprintf(&b, ", sessions %v", sessions)
		}
		fmt.Fprintf(&b, " [%s]", m.SessionsInterval)
	}
	fmt.Fprintf(&b, "; log lines through %s kept", n.LogsUntil.UTC().Format(time.RFC3339Nano))
	for _, l := range n.Logs {
		fmt.Fprintf(&b, " %s=%d", l.Daemon, len(l.Lines))
		if l.Truncated {
			b.WriteString("(truncated)")
		}
		if l.Error != "" {
			fmt.Fprintf(&b, "(%s)", l.Error)
		}
	}
	b.WriteString(" in service-map-lifecycle-state.json")
	return b.String()
}

// nativeState requests the fixture's observations for the window from
// cell.since to now, on a context of its own so that it also runs after the
// cell's context ended, and summarizes the receipt.
func (cell *serviceLifecycleCell) nativeState(t *testing.T, label string) string {
	t.Helper()
	n, unread := cell.nativeReceipt(t, label)
	if unread != "" {
		return unread
	}
	return n.String()
}

// nativeReceipt requests and reads the receipt nativeState summarizes;
// unread is the text that replaces the summary when it cannot be read.
func (cell *serviceLifecycleCell) nativeReceipt(t *testing.T, label string) (n serviceLifecycleNative, unread string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	until := time.Now()
	global := cell.client.Snapshot().GlobalID
	if err := testcluster.RequestControl(ctx, cell.control, "service-map-lifecycle-state", "service-map-lifecycle-state-completed",
		label, fmt.Sprint(cell.since.UnixMilli()), fmt.Sprint(until.UnixMilli()), fmt.Sprint(global)); err != nil {
		return n, fmt.Sprintf("native state unread (%v)", err)
	}
	data, err := os.ReadFile(filepath.Join(cell.control, "service-map-lifecycle-state.json"))
	if err == nil && len(data) > 32<<20 {
		err = fmt.Errorf("receipt of %d bytes", len(data))
	}
	if err == nil {
		err = json.Unmarshal(data, &n)
	}
	if err == nil && n.Label != label {
		err = fmt.Errorf("receipt label %q", n.Label)
	}
	if err != nil {
		return serviceLifecycleNative{}, fmt.Sprintf("native state receipt unread (%v)", err)
	}
	return n, ""
}

// The receipt is the fixture's serviceMapLifecycleStateReceipt
// (integration/fixture/service_map_lifecycle_state.go); a field read under
// another name would be reported as zero.
func TestServiceLifecycleNativeReport(t *testing.T) {
	receipt := `{"label":"failed-recovery","since":"2026-12-02T03:09:30Z","until":"2026-12-02T03:16:00Z","observed_at":"2026-12-02T03:16:04Z","client_global_id":4410,
"logs_until":"2026-12-02T03:16:11.300Z",
"mgr_map":{"epoch":31,"active_name":"x","active_gid":4120,"available":true,"standbys":[{"name":"y","gid":4133}],"interval":{"started":"2026-12-02T03:16:00.050Z","ended":"2026-12-02T03:16:00.080Z"}},
"quorum":{"leader":"b","quorum":["b","c"],"election_epoch":14,"interval":{"started":"2026-12-02T03:16:00.080Z","ended":"2026-12-02T03:16:00.100Z"}},
"monitors":[{"name":"a","service_map_binding":{"monmap_epoch":1,"rank":0},"service_map":{"source":"unavailable","reason":"OSError: connect timed out","holders":[],"interval":{"started":"2026-12-02T03:16:00.100Z","ended":"2026-12-02T03:16:10.300Z"}},"state_error":"admin socket: stopped","state_interval":{"started":"2026-12-02T03:16:10.300Z","ended":"2026-12-02T03:16:10.400Z"},"sessions":[],"sessions_error":"admin socket: stopped","sessions_interval":{"started":"2026-12-02T03:16:10.400Z","ended":"2026-12-02T03:16:10.500Z"}},
{"name":"b","service_map_binding":{"monmap_epoch":1,"rank":1},"service_map":{"source":"attributed","service_map_epoch":12,"holders":[{"daemon":"h-a","gid":4401,"start_epoch":9},{"daemon":"h-b","gid":4402,"start_epoch":11}],"reply_monmap_epoch":1,"interval":{"started":"2026-12-02T03:16:10.500Z","ended":"2026-12-02T03:16:11.000Z"}},"state":"leader","election_epoch":14,"state_interval":{"started":"2026-12-02T03:16:11Z","ended":"2026-12-02T03:16:11.100Z"},"sessions":[{"name":"client.admin","global_id":4410,"open":true,"authenticated":true,"global_id_status":"reclaim_ok"}],"sessions_interval":{"started":"2026-12-02T03:16:11.100Z","ended":"2026-12-02T03:16:11.200Z"}},
{"name":"c","service_map_binding":{"monmap_epoch":1,"rank":2},"service_map":{"source":"unattributed","reason":"reply monmap e2 is not the binding's e1","holders":[],"reply_monmap_epoch":2},"state":"peon","state_interval":{},"sessions":[],"sessions_interval":{}}],
"logs":[{"daemon":"mon.a","lines":["l1","l2"],"truncated":false},{"daemon":"mgr.x","lines":[],"truncated":true,"error":"container log exceeds its bound"}]}`
	var n serviceLifecycleNative
	if err := json.Unmarshal([]byte(receipt), &n); err != nil {
		t.Fatal(err)
	}
	got := n.String()
	for _, want := range []string{
		"native at 2026-12-02T03:16:04Z: quorum [b c] leader b election epoch 14 [03:16:00.080-03:16:00.100]",
		"MgrMap e31 active x (4120) available=true standbys [y] [03:16:00.050-03:16:00.080]",
		"mon.a state unread [03:16:10.300-03:16:10.400], ServiceMap unavailable (OSError: connect timed out) [03:16:00.100-03:16:10.300], sessions unread [03:16:10.400-03:16:10.500]",
		"mon.b leader [03:16:11.000-03:16:11.100], ServiceMap e12 with 2 ceph-msgr daemons (rank 1 of monmap e1) [03:16:10.500-03:16:11.000], sessions [client.admin/4410 open=true] [03:16:11.100-03:16:11.200]",
		"mon.c peon [00:00:00.000-00:00:00.000], ServiceMap unattributed (reply monmap e2 is not the binding's e1), sessions []",
		"log lines through 2026-12-02T03:16:11.3Z kept mon.a=2 mgr.x=0(truncated)(container log exceeds its bound) in service-map-lifecycle-state.json",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("%q lacks %q", got, want)
		}
	}
	for _, cause := range []string{"missed", "stall", "behind", "not advancing", "because"} {
		if strings.Contains(got, cause) {
			t.Errorf("%q names a cause (%q)", got, cause)
		}
	}
	state := serviceLifecycleGoState{At: time.Date(2026, 12, 2, 3, 16, 3, 0, time.UTC), Source: "mon.b", Observed: "mon.b", ClientMON: "mon.b", Ready: true, SlotHeld: true, GlobalID: 4410, MgrEpoch: 31, MgrActive: "x"}.String()
	if want := "Go at 2026-12-02T03:16:03Z: watch registered on mon.b, last registered on mon.b, client MON mon.b admitted=true, slot held=true, terminal=<nil>, auth refusal=<nil>, global_id 4410, MgrMap e31 active \"x\""; state != want {
		t.Errorf("Go state %q, want %q", state, want)
	}
}

func TestServiceLifecycleHolderOutlivesTheCell(t *testing.T) {
	requested := time.Date(2026, 12, 2, 3, 56, 33, 0, time.UTC)
	ctx, cancel := context.WithDeadline(context.Background(), requested.Add(5*time.Minute))
	defer cancel()
	if err := serviceLifecycleHolderOutlives(ctx, requested, nativeServiceHolderReady{LifetimeSeconds: 420}); err != nil {
		t.Fatal(err)
	}
	// The former 120 s cap ends inside a 6-minute cell: the holder's own
	// exit could remove an entry the recovery predicate requires.
	for _, lifetime := range []int{120, 300} {
		if err := serviceLifecycleHolderOutlives(ctx, requested, nativeServiceHolderReady{LifetimeSeconds: lifetime}); err == nil {
			t.Errorf("a %d s cap was admitted for a cell ending 300 s after the request", lifetime)
		}
	}
	if err := serviceLifecycleHolderOutlives(context.Background(), requested, nativeServiceHolderReady{LifetimeSeconds: 420}); err == nil {
		t.Error("a cell without a bound was admitted")
	}
}

func TestServiceLifecycleHolderStateReport(t *testing.T) {
	epoch := uint32(12)
	for _, c := range []struct {
		r    nativeServiceHolderReceipt
		err  error
		want string
	}{
		{nativeServiceHolderReceipt{Holder: &nativeServiceHolderProcess{Alive: true}, View: &nativeServiceHolderView{Epoch: &epoch, Present: true}}, nil, "holder A alive, listed=true at MGR epoch 12"},
		{nativeServiceHolderReceipt{Holder: &nativeServiceHolderProcess{Exited: &nativeServiceHolderExit{Reason: "expired"}}, View: &nativeServiceHolderView{Epoch: &epoch}}, nil, "holder A exited (expired), listed=false at MGR epoch 12"},
		{nativeServiceHolderReceipt{Holder: &nativeServiceHolderProcess{}}, nil, "holder A not alive, unread"},
		{nativeServiceHolderReceipt{}, nil, "holder A without a process state"},
		{nativeServiceHolderReceipt{}, context.DeadlineExceeded, "holder A unread (context deadline exceeded)"},
	} {
		if got := serviceLifecycleHolderState("holder A", c.r, c.err); got != c.want {
			t.Errorf("%q, want %q", got, c.want)
		}
	}
}
