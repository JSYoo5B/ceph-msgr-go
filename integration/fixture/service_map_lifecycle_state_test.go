package main

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestServiceMapLifecycleWindowKeepsStampedLinesWithinTheWindow(t *testing.T) {
	log := strings.Join([]string{
		"2026-12-02T03:10:00.000+0000 7f00 -1 before the window",
		"2026-12-02T03:10:05.000+0000 7f00  0 cephx_client: could not verify service_ticket reply",
		"continuation of the line above",
		"2026-12-02T03:10:06.500000+0000 7f00  0 mon.b@1(electing) e3 handle_timecheck",
		"2026-12-02T03:10:07.000+0000 7f00  0 after the window",
		"unstamped line after the window",
	}, "\n")
	since := time.Date(2026, 12, 2, 3, 10, 5, 0, time.UTC)
	until := time.Date(2026, 12, 2, 3, 10, 6, 900_000_000, time.UTC)
	lines, truncated, err := scanServiceMapLifecycleWindow(strings.NewReader(log), since, until, 1<<20, 1<<20)
	if err != nil || truncated {
		t.Fatal(err, truncated)
	}
	want := []string{
		"2026-12-02T03:10:05.000+0000 7f00  0 cephx_client: could not verify service_ticket reply",
		"continuation of the line above",
		"2026-12-02T03:10:06.500000+0000 7f00  0 mon.b@1(electing) e3 handle_timecheck",
	}
	if !reflect.DeepEqual(lines, want) {
		t.Fatalf("window %q, want %q", lines, want)
	}
	// A window over its byte bound is kept up to the bound and marked.
	lines, truncated, err = scanServiceMapLifecycleWindow(strings.NewReader(log), since, until, 1<<20, len(want[0])+1)
	if err != nil || !truncated || !reflect.DeepEqual(lines, want[:1]) {
		t.Fatalf("bounded window %q truncated=%t err=%v", lines, truncated, err)
	}
	// A log over its read bound is never a complete window.
	if _, _, err := scanServiceMapLifecycleWindow(strings.NewReader(log), since, until, 64, 1<<20); !errors.Is(err, errContainerLogExceedsBound) {
		t.Fatalf("unbounded log: %v", err)
	}
}

func TestServiceMapLifecycleDecodersKeepOnlyIdentities(t *testing.T) {
	status := `{"servicemap":{"epoch":12,"services":{"ceph-msgr":{"daemons":{"summary":"","h-b":{"gid":4402,"start_epoch":11,"metadata":{"ceph_msgr_pad_0001":"secret-looking"}},"h-a":{"gid":4401,"start_epoch":9}}},"rgw":{"daemons":{"x":{"gid":7}}}}}}`
	epoch, holders, err := decodeServiceMapLifecycleStatus([]byte(status), nil)
	want := []serviceMapLifecycleHolder{{"h-a", 4401, 9}, {"h-b", 4402, 11}}
	if err != nil || epoch != 12 || !reflect.DeepEqual(holders, want) {
		t.Fatalf("status %d %+v %v", epoch, holders, err)
	}
	if _, _, err := decodeServiceMapLifecycleStatus([]byte(`{"health":{}}`), nil); err == nil {
		t.Fatal("status without a servicemap was accepted")
	}
	sessions := `[{"name":"client.4410 v2:172.18.0.9:0/1","entity_name":"client.admin","con_type":"client","open":true,"authenticated":true,"global_id":4410,"global_id_status":"reclaim_ok","caps":{"text":"allow *"}},
	{"entity_name":"mgr.x","con_type":"mgr","open":true,"authenticated":true,"global_id":4120,"global_id_status":"new_ok"},
	{"entity_name":"client.other","con_type":"client","open":true,"authenticated":true,"global_id":4999,"global_id_status":"new_ok"}]`
	got, err := decodeServiceMapLifecycleSessions([]byte(sessions), nil, 4410)
	wantSessions := []serviceMapLifecycleSession{{"client.admin", 4410, true, true, "reclaim_ok"}, {"mgr.x", 4120, true, true, "new_ok"}}
	if err != nil || !reflect.DeepEqual(got, wantSessions) {
		t.Fatalf("sessions %+v %v", got, err)
	}
	quorum := `{"election_epoch":14,"quorum_names":["b","c"],"quorum_leader_name":"b","monmap":{"mons":[{"name":"b","public_addrs":{"addrvec":[{"type":"v2","addr":"172.18.0.3:3300","nonce":0},{"type":"v1","addr":"172.18.0.3:6789","nonce":0}]}}]}}`
	q, err := decodeServiceMapLifecycleQuorum([]byte(quorum), nil)
	if err != nil || q.Leader != "b" || q.ElectionEpoch != 14 || !reflect.DeepEqual(q.Quorum, []string{"b", "c"}) {
		t.Fatalf("quorum %+v %v", q, err)
	}
	mgr := `{"epoch":31,"active_gid":4120,"active_name":"x","available":true,"standbys":[{"gid":4133,"name":"y","available_modules":[]}]}`
	m, err := decodeServiceMapLifecycleMgrMap([]byte(mgr), nil)
	if err != nil || m.Epoch != 31 || m.ActiveName != "x" || m.ActiveGID != 4120 || !m.Available || !reflect.DeepEqual(m.Standbys, []serviceMapLifecycleStandby{{"y", 4133}}) {
		t.Fatalf("mgr map %+v %v", m, err)
	}
	if !serviceLifecycleLabel("failed-recovery") || serviceLifecycleLabel("bad label") || serviceLifecycleLabel("") {
		t.Fatal("label admission")
	}
}

// The log windows end at the later of the requested end and the last read,
// so the observations they are compared with stay inside them.
func TestServiceMapLifecycleLogsRunThroughTheObservations(t *testing.T) {
	requested := time.Date(2026, 12, 2, 3, 16, 0, 0, time.UTC)
	if got := serviceMapLifecycleLogsUntil(requested, requested.Add(40*time.Second)); !got.Equal(requested.Add(40 * time.Second)) {
		t.Fatalf("logs until %s", got)
	}
	if got := serviceMapLifecycleLogsUntil(requested, requested.Add(-time.Second)); !got.Equal(requested) {
		t.Fatalf("logs until %s", got)
	}
}
