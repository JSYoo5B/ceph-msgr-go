package control_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// The receipt is the fixture's serviceMapLifecycleStateReceipt; a field read under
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
