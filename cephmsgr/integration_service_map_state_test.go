package cephmsgr

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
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
//     quorum and its leader, the ServiceMap each MON holds read from that MON
//     alone, the MON each MGR session and the Go client's session is on, and
//     the MON and MGR log lines from 30 s before the cell stopped a MON (or
//     from the cell's start) to the request, kept in the public receipt
//     service-map-lifecycle-state.json.
//
// The native observations do not go through the Go client. They are taken
// after the failed read returned, so, like the samples, they say what each
// source showed and when, and name no cause. The cell also records them once
// its watch recovered, so that a passing run leaves the same window to
// compare with.

// serviceLifecycleLogLead is how long before the MON stop the log window
// starts.
const serviceLifecycleLogLead = 30 * time.Second

// serviceLifecycleCell is the lifecycle cell's one client, watch and cursor.
type serviceLifecycleCell struct {
	client  *Client
	watch   *ServiceMapStream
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
func (cell *serviceLifecycleCell) read(t *testing.T, ctx context.Context, label, token string, accept func(ServiceMap) bool) ServiceMap {
	t.Helper()
	m, samples, err := cell.cursor.read(func() (ServiceMap, error) { return cell.watch.Next(ctx) }, accept)
	if err != nil {
		t.Fatalf("ServiceMap lifecycle watch: %v; %s", err, cell.report(t, label, token, *samples, accept))
	}
	return m
}

// report takes the Go state, then the native state, then the samples.
func (cell *serviceLifecycleCell) report(t *testing.T, label, token string, s serviceLifecycleSamples, accept func(ServiceMap) bool) string {
	t.Helper()
	state := cell.goState()
	native := cell.nativeState(t, label)
	return fmt.Sprintf("%s; %s; %s; %s", state, native, cell.holderStates(), serviceLifecycleObserve(t, cell.control, token, s, 15*time.Second, accept))
}

// holderStates observes every started holder: whether its process is alive
// or why it exited, and whether the MGR's received map lists it.
func (cell *serviceLifecycleCell) holderStates() string {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	states := make([]string, len(cell.holders))
	for i, token := range cell.holders {
		r, err := observeNativeServiceHolder(ctx, cell.control, token, "observe")
		states[i] = serviceLifecycleHolderState(fmt.Sprintf("holder %c", 'A'+i), r, err)
	}
	return strings.Join(states, ", ")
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
	c.mu.Lock()
	s := serviceLifecycleGoState{
		At:     time.Now(),
		Source: serviceLifecyclePeer(w.watch.source), Observed: serviceLifecyclePeer(w.watch.observed),
		ClientMON: serviceLifecyclePeer(c.mon), Ready: c.monReady, SlotHeld: c.serviceMapWatch == w,
		Terminal: w.watch.terminal, AuthErr: c.authErr,
	}
	c.mu.Unlock()
	snapshot := c.Snapshot()
	s.GlobalID, s.MgrEpoch, s.MgrActive = snapshot.GlobalID, snapshot.Manager.MapEpoch, snapshot.Manager.Name
	return s
}

func serviceLifecyclePeer(s *session.Session) string {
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
	ObservedAt time.Time `json:"observed_at"`
	MgrMap     struct {
		Epoch      uint32 `json:"epoch"`
		ActiveName string `json:"active_name"`
		ActiveGID  uint64 `json:"active_gid"`
		Available  bool   `json:"available"`
		Standbys   []struct {
			Name string `json:"name"`
		} `json:"standbys"`
		Error string `json:"error"`
	} `json:"mgr_map"`
	Quorum struct {
		Leader        string   `json:"leader"`
		Quorum        []string `json:"quorum"`
		ElectionEpoch uint64   `json:"election_epoch"`
		Error         string   `json:"error"`
	} `json:"quorum"`
	Monitors []struct {
		Name            string `json:"name"`
		ServiceMapEpoch uint32 `json:"service_map_epoch"`
		Holders         []struct {
			Daemon string `json:"daemon"`
		} `json:"holders"`
		StatusError string `json:"status_error"`
		State       string `json:"state"`
		StateError  string `json:"state_error"`
		Sessions    []struct {
			Name     string `json:"name"`
			GlobalID uint64 `json:"global_id"`
			Open     bool   `json:"open"`
		} `json:"sessions"`
		SessionsError string `json:"sessions_error"`
	} `json:"monitors"`
	Logs []struct {
		Daemon    string   `json:"daemon"`
		Lines     []string `json:"lines"`
		Truncated bool     `json:"truncated"`
		Error     string   `json:"error"`
	} `json:"logs"`
}

func (n serviceLifecycleNative) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "native at %s: ", n.ObservedAt.UTC().Format(time.RFC3339Nano))
	if n.Quorum.Error != "" {
		fmt.Fprintf(&b, "quorum unread (%s)", n.Quorum.Error)
	} else {
		fmt.Fprintf(&b, "quorum %v leader %s election epoch %d", n.Quorum.Quorum, n.Quorum.Leader, n.Quorum.ElectionEpoch)
	}
	if n.MgrMap.Error != "" {
		fmt.Fprintf(&b, ", MgrMap unread (%s)", n.MgrMap.Error)
	} else {
		standbys := make([]string, len(n.MgrMap.Standbys))
		for i, s := range n.MgrMap.Standbys {
			standbys[i] = s.Name
		}
		fmt.Fprintf(&b, ", MgrMap e%d active %s (%d) available=%t standbys %v", n.MgrMap.Epoch, n.MgrMap.ActiveName, n.MgrMap.ActiveGID, n.MgrMap.Available, standbys)
	}
	for _, m := range n.Monitors {
		fmt.Fprintf(&b, "; mon.%s", m.Name)
		if m.StateError != "" {
			b.WriteString(" state unread")
		} else {
			fmt.Fprintf(&b, " %s", m.State)
		}
		if m.StatusError != "" {
			fmt.Fprintf(&b, ", ServiceMap unread (%s)", m.StatusError)
		} else {
			fmt.Fprintf(&b, ", ServiceMap e%d with %d ceph-msgr daemons", m.ServiceMapEpoch, len(m.Holders))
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
	}
	b.WriteString("; log lines kept")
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
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	until := time.Now()
	global := cell.client.Snapshot().GlobalID
	if err := testcluster.RequestControl(ctx, cell.control, "service-map-lifecycle-state", "service-map-lifecycle-state-completed",
		label, fmt.Sprint(cell.since.UnixMilli()), fmt.Sprint(until.UnixMilli()), fmt.Sprint(global)); err != nil {
		return fmt.Sprintf("native state unread (%v)", err)
	}
	data, err := os.ReadFile(filepath.Join(cell.control, "service-map-lifecycle-state.json"))
	var n serviceLifecycleNative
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
		return fmt.Sprintf("native state receipt unread (%v)", err)
	}
	return n.String()
}

// The receipt is the fixture's serviceMapLifecycleStateReceipt
// (integration/fixture/service_map_lifecycle_state.go); a field read under
// another name would be reported as zero.
func TestServiceLifecycleNativeReport(t *testing.T) {
	receipt := `{"label":"failed-recovery","since":"2026-12-02T03:09:30Z","until":"2026-12-02T03:16:00Z","observed_at":"2026-12-02T03:16:04Z","client_global_id":4410,
"mgr_map":{"epoch":31,"active_name":"x","active_gid":4120,"available":true,"standbys":[{"name":"y","gid":4133}]},
"quorum":{"leader":"b","quorum":["b","c"],"election_epoch":14},
"monitors":[{"name":"a","service_map_epoch":0,"holders":[],"status_error":"exit=1 complete=true timed_out=false: timed out","state_error":"admin socket: stopped","sessions":[],"sessions_error":"admin socket: stopped"},
{"name":"b","service_map_epoch":12,"holders":[{"daemon":"h-a","gid":4401,"start_epoch":9},{"daemon":"h-b","gid":4402,"start_epoch":11}],"state":"leader","election_epoch":14,"sessions":[{"name":"client.admin","global_id":4410,"open":true,"authenticated":true,"global_id_status":"reclaim_ok"}]}],
"logs":[{"daemon":"mon.a","lines":["l1","l2"],"truncated":false},{"daemon":"mgr.x","lines":[],"truncated":true,"error":"container log exceeds its bound"}]}`
	var n serviceLifecycleNative
	if err := json.Unmarshal([]byte(receipt), &n); err != nil {
		t.Fatal(err)
	}
	got := n.String()
	for _, want := range []string{
		"native at 2026-12-02T03:16:04Z: quorum [b c] leader b election epoch 14",
		"MgrMap e31 active x (4120) available=true standbys [y]",
		"mon.a state unread, ServiceMap unread (exit=1 complete=true timed_out=false: timed out), sessions unread",
		"mon.b leader, ServiceMap e12 with 2 ceph-msgr daemons, sessions [client.admin/4410 open=true]",
		"log lines kept mon.a=2 mgr.x=0(truncated)(container log exceeds its bound) in service-map-lifecycle-state.json",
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
