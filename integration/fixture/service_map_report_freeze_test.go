package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// fakeFreezeSocket answers config get, set and unset of one option.
type fakeFreezeSocket struct {
	value, fallback string
	calls           []string
	fail            string
}

func (f *fakeFreezeSocket) socket(_ context.Context, args ...string) ([]byte, error) {
	call := strings.Join(args, " ")
	f.calls = append(f.calls, call)
	if f.fail != "" && strings.HasPrefix(call, f.fail) {
		return nil, errors.New("admin socket: refused")
	}
	switch args[1] {
	case "get":
		return []byte(`{"` + args[2] + `":"` + f.value + `"}`), nil
	case "set":
		f.value = args[3]
	case "unset":
		f.value = f.fallback
	}
	return []byte("{}"), nil
}

func TestServiceMapFreezeChangeReadsBack(t *testing.T) {
	f := &fakeFreezeSocket{value: "2", fallback: "2"}
	d := serviceMapFreezeChange(context.Background(), "mgr.x", "mgr_tick_period", serviceMapFreezeTick, f.socket)
	if d.Error != "" || d.Before != "2" || d.Set != "3600" || d.Readback != "3600" || d.Interval.Ended.Before(d.Interval.Started) {
		t.Fatalf("set %+v", d)
	}
	d = serviceMapFreezeChange(context.Background(), "mgr.x", "mgr_tick_period", "", f.socket)
	if d.Error != "" || d.Before != "3600" || d.Set != "(unset)" || d.Readback != "2" {
		t.Fatalf("unset %+v", d)
	}
	want := []string{"config get mgr_tick_period", "config set mgr_tick_period 3600", "config get mgr_tick_period",
		"config get mgr_tick_period", "config unset mgr_tick_period", "config get mgr_tick_period"}
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls %q", f.calls)
	}
	// A stopped daemon's socket refuses; nothing is set and the error is kept.
	f = &fakeFreezeSocket{value: "30", fail: "config get"}
	d = serviceMapFreezeChange(context.Background(), "mon.a", "mon_mgr_beacon_grace", serviceMapFreezeGrace, f.socket)
	if d.Error == "" || d.Readback != "" || len(f.calls) != 1 {
		t.Fatalf("refused %+v %q", d, f.calls)
	}
	for _, c := range []struct {
		data string
		err  error
	}{{`{"debug_mgr":"2/5"}`, nil}, {`not json`, nil}, {``, errors.New("stopped")}} {
		if _, err := decodeServiceMapFreezeOption("mgr_tick_period", []byte(c.data), c.err); err == nil {
			t.Errorf("%q %v accepted", c.data, c.err)
		}
	}
}

// The MONs of Quincy and Reef would drop the MGRs on a host that has not been up for the
// grace, so the freeze names the uptime instead.
func TestServiceMapFreezeRefusesAYoungHost(t *testing.T) {
	for clock, want := range map[string]string{
		"180.01\n":         "",
		"899.5\n":          "", // too young for a grace of 15 minutes
		"6300000.123456\n": "",
		"179.9\n":          "up for 3m0s, but a mon_mgr_beacon_grace of 3m0s",
		"42.25\n":          "up for 42s, but a mon_mgr_beacon_grace of 3m0s",
		"":                 "read the uptime",
		"Traceback":        "read the uptime",
	} {
		err := serviceMapFreezeHostAge(clock)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("clock %q: %v, want %q", clock, err, want)
		}
	}
	for number, want := range map[uint8]bool{17: true, 18: true, 19: false, 20: false, 21: false} {
		if got := serviceMapFreezeNeedsUptime(cephRelease{Number: number}); got != want {
			t.Errorf("release %d needs an uptime: %t, want %t", number, got, want)
		}
	}
}

func TestServiceMapFreezePendingNamesTheOwnedDaemons(t *testing.T) {
	data := `{"ceph-msgr":{"holder-b":{"status_stamp":"0.000000","last_beacon":"0.000000","status":{}},"holder-a":{"status":{}}},"rgw":{"x":{}}}`
	daemons, err := decodeServiceMapFreezePending([]byte(data), nil)
	if err != nil || !slices.Equal(daemons, []string{"holder-a", "holder-b"}) {
		t.Fatalf("daemons %q err %v", daemons, err)
	}
	if daemons, err := decodeServiceMapFreezePending([]byte(`{}`), nil); err != nil || daemons == nil || len(daemons) != 0 {
		t.Fatalf("empty %q %v", daemons, err)
	}
	for _, c := range []struct {
		data string
		err  error
	}{{`not json`, nil}, {`null`, nil}, {`{"ceph-msgr":[]}`, nil}, {``, errors.New("exit=1")}} {
		if _, err := decodeServiceMapFreezePending([]byte(c.data), c.err); err == nil {
			t.Errorf("%q %v accepted", c.data, c.err)
		}
	}
}

// The control's receipt is copied with the fixture's diagnostics.
func TestSaveMetadataCopiesTheReportFreezeReceipt(t *testing.T) {
	out, diagnostics := t.TempDir(), t.TempDir()
	for _, name := range []string{"service-map-report-freeze.json", "service-map-report-freeze.json.tmp"} {
		if err := os.WriteFile(filepath.Join(out, name), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := saveMetadata(out, diagnostics); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(diagnostics, "service-map-report-freeze.json")); err != nil {
		t.Fatal("receipt not copied", err)
	}
	if _, err := os.Stat(filepath.Join(diagnostics, "service-map-report-freeze.json.tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("temporary receipt copied", err)
	}
}

func TestServiceMapGraceRequiresEveryRunningMON(t *testing.T) {
	good := serviceMapFreezeDaemon{Readback: serviceMapFreezeGrace}
	failed := serviceMapFreezeDaemon{Daemon: "mon.a", Error: "socket unavailable"}
	changed := []serviceMapFreezeDaemon{failed, good, good}
	exited := func(int) (bool, error) { return true, nil }
	if err := serviceMapGraceConfirmed(changed, exited); err != nil {
		t.Fatal(err)
	}
	if err := serviceMapGraceConfirmed(changed, func(int) (bool, error) { return false, nil }); err == nil || !strings.Contains(err.Error(), "socket unavailable") {
		t.Fatal(err)
	}
	unknown := errors.New("inspection failed")
	if err := serviceMapGraceConfirmed(changed, func(int) (bool, error) { return false, unknown }); !errors.Is(err, unknown) {
		t.Fatal(err)
	}
	if err := serviceMapGraceConfirmed(changed[:2], exited); err == nil {
		t.Fatal("freeze without a majority")
	}
	changed[1].Readback = "30"
	if err := serviceMapGraceConfirmed(changed, exited); err == nil || !strings.Contains(err.Error(), "readback") {
		t.Fatal(err)
	}
}
