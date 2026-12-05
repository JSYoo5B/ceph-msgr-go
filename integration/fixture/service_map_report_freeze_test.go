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
