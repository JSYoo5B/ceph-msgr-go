package main

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	ctdiagnostics "github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

func TestManagerFailoverReadyRequiresExactOwnedActiveAndStandby(t *testing.T) {
	names := map[string]bool{"a": true, "b": true}
	status := ceph.ManagerStatus{Available: true, ActiveName: "a", ActiveGID: 100}
	if managerFailoverReady(status, names) {
		t.Fatal("available active alone cannot support failover")
	}
	status.Standbys = append(status.Standbys, struct {
		Name string `json:"name"`
		GID  uint64 `json:"gid"`
	}{Name: "b", GID: 200})
	if !managerFailoverReady(status, names) {
		t.Fatal("healthy owned active and standby rejected")
	}
	for _, invalid := range []string{"a", "unknown", ""} {
		status.Standbys[0].Name = invalid
		if managerFailoverReady(status, names) {
			t.Fatal("invalid standby accepted", invalid)
		}
	}
	status.Standbys[0].Name, status.Standbys[0].GID = "b", 0
	if managerFailoverReady(status, names) {
		t.Fatal("unregistered standby accepted")
	}
	status.Standbys[0].GID = status.ActiveGID
	if managerFailoverReady(status, names) {
		t.Fatal("same GID in two daemon slots accepted")
	}
}

type managerPreparationFrame struct {
	state   ceph.ManagerStatus
	lines   map[string]string
	refused map[string][]uint64 // MON-attributed reclaim refusals per daemon.
}

type fakeManagerPreparation struct {
	frames   []managerPreparationFrame
	index    int
	events   []string
	receipts []managerPreparationReceipt
	startErr error
}

func managerMap(epoch uint64, active, standby uint64) ceph.ManagerStatus {
	state := ceph.ManagerStatus{Epoch: epoch}
	if active != 0 {
		state.Available, state.ActiveName, state.ActiveGID = true, "a", active
	}
	if standby != 0 {
		state.Standbys = append(state.Standbys, struct {
			Name string `json:"name"`
			GID  uint64 `json:"gid"`
		}{Name: "b", GID: standby})
	}
	return state
}

func (f *fakeManagerPreparation) backend() managerPreparationBackend {
	return managerPreparationBackend{
		rejection: func(ctx context.Context, name string) (managerRefusal, error) {
			f.events = append(f.events, "log:"+name)
			frame := f.frames[f.index]
			return managerRefusal{Line: frame.lines[name], Refused: frame.refused[name]}, ctx.Err()
		},
		observe: func(ctx context.Context) (ceph.ManagerStatus, error) {
			f.events = append(f.events, "map")
			return f.frames[f.index].state, ctx.Err()
		},
		stop: func(ctx context.Context, name string) error {
			f.events = append(f.events, "stop:"+name)
			return ctx.Err()
		},
		start: func(ctx context.Context, name string) error {
			f.events = append(f.events, "start:"+name)
			return errors.Join(f.startErr, ctx.Err())
		},
		record: func(receipt managerPreparationReceipt) error {
			f.events = append(f.events, "record:"+receipt.Daemon)
			f.receipts = append(f.receipts, receipt)
			return nil
		},
		wait: func(ctx context.Context) error {
			f.events = append(f.events, "wait")
			f.index++
			if f.index == len(f.frames) {
				return errors.New("script exhausted without readiness")
			}
			return ctx.Err()
		},
	}
}

func (f *fakeManagerPreparation) controls() []string {
	var events []string
	for _, event := range f.events {
		if strings.HasPrefix(event, "stop:") || strings.HasPrefix(event, "start:") {
			events = append(events, event)
		}
	}
	return events
}

func TestManagerPreparationRejectsStaleSlotsThenRestartsEachOnceAndRequiresNewGIDs(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{
		{managerMap(44, 100, 200), map[string]string{"a": "first-a-refusal", "b": "first-b-refusal"}, map[string][]uint64{"a": {100, 101}, "b": {200}}},
		{managerMap(45, 0, 0), map[string]string{"a": "latest-a-refusal", "b": "latest-b-refusal"}, map[string][]uint64{"a": {100, 101}, "b": {200}}},
		{managerMap(46, 100, 200), nil, nil}, // Clean process logs cannot bless the old registered GIDs.
		{managerMap(47, 300, 400), nil, nil},
	}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err != nil {
		t.Fatal(err)
	}
	if f.index != 3 || !reflect.DeepEqual(f.controls(), []string{"stop:a", "start:a", "stop:b", "start:b"}) {
		t.Fatal("stale membership passed or restart repeated", f.index, f.controls())
	}
	if len(f.receipts) != 4 {
		t.Fatal("first registered refusals and missing restart intents not retained", f.receipts)
	}
	for i, receipt := range f.receipts[:2] {
		if !receipt.Registered || receipt.Epoch != 44 || receipt.GID != uint64(100*(i+1)) || receipt.NativeRejection != []string{"first-a-refusal", "first-b-refusal"}[i] ||
			receipt.Action != managerActionRegisteredRefusal || !slices.Contains(receipt.RefusedGlobalIDs, receipt.GID) {
			t.Fatal("first refusal identity was replaced", receipt)
		}
	}
	for i, receipt := range f.receipts[2:] {
		if receipt.Registered || receipt.Epoch != 45 || receipt.NativeRejection != f.receipts[i].NativeRejection ||
			receipt.Action != managerActionRestoreMissing || !reflect.DeepEqual(receipt.RefusedGlobalIDs, f.receipts[i].RefusedGlobalIDs) {
			t.Fatal("restart lost first native refusal", receipt)
		}
	}
	if !reflect.DeepEqual(f.events[:3], []string{"log:a", "log:b", "map"}) {
		t.Fatal("readiness checked before latest native logs", f.events)
	}
}

func TestManagerPreparationHealthyMembershipPerformsNoRestartOrReceipt(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{{state: managerMap(44, 100, 200)}}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err != nil {
		t.Fatal(err)
	}
	if len(f.controls()) != 0 || len(f.receipts) != 0 || f.index != 0 {
		t.Fatal("healthy fixture mutated", f)
	}
}

func TestManagerPreparationNewGIDWithSameProcessRefusalDoesNotInferHealth(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{
		{managerMap(44, 100, 200), map[string]string{"a": "native-refusal"}, map[string][]uint64{"a": {100}}},
		{managerMap(45, 300, 200), map[string]string{"a": "native-refusal"}, map[string][]uint64{"a": {100}}},
	}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err == nil {
		t.Fatal("same process refusal plus new GID incorrectly admitted")
	}
	if len(f.controls()) != 0 || len(f.receipts) != 1 || f.receipts[0].GID != 100 {
		t.Fatal("present refused daemon restarted or first evidence overwritten", f)
	}
}

func TestManagerPreparationRejectsOutsideAndDuplicateIdentitiesWithoutControls(t *testing.T) {
	valid := managerMap(44, 100, 200)
	for _, fault := range []string{"outside active", "outside standby", "same name", "same gid", "zero epoch", "duplicate owned"} {
		state := valid
		state.Standbys = append(state.Standbys[:0:0], valid.Standbys...)
		owned := []string{"a", "b"}
		switch fault {
		case "outside active":
			state.ActiveName = "other"
		case "outside standby":
			state.Standbys[0].Name = "other"
		case "same name":
			state.Standbys[0].Name = "a"
		case "same gid":
			state.Standbys[0].GID = 100
		case "zero epoch":
			state.Epoch = 0
		case "duplicate owned":
			owned = []string{"a", "a"}
		}
		f := fakeManagerPreparation{frames: []managerPreparationFrame{{state: state}}}
		want := "outside or duplicate identity"
		switch fault {
		case "duplicate owned":
			want = "two unique owned daemons"
		case "zero epoch":
			want = "invalid native MGR preparation map identity"
		}
		if err := prepareManagerFailoverWithBackend(context.Background(), owned, f.backend(), time.Second); err == nil || !strings.Contains(err.Error(), want) || len(f.controls()) != 0 || len(f.receipts) != 0 {
			t.Error("invalid ownership allowed preparation", fault, err, f)
		}
	}
}

func TestManagerPreparationFailedStartRetainsFirstRefusalWithoutReplay(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{{managerMap(45, 100, 0), map[string]string{"b": "native-refusal"}, nil}}, startErr: errors.New("start failed")}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err == nil || !strings.Contains(err.Error(), "start failed") {
		t.Fatal("failed start not returned", err)
	}
	if !reflect.DeepEqual(f.controls(), []string{"stop:b", "start:b"}) || len(f.receipts) != 1 || f.receipts[0].NativeRejection != "native-refusal" || f.receipts[0].Registered {
		t.Fatal("failed start lost original receipt or replayed control", f)
	}
}

func TestManagerPreparationMissingWithoutExplicitRefusalIsNeverRestarted(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{{state: managerMap(45, 100, 0)}}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err == nil {
		t.Fatal("missing standby admitted")
	}
	if len(f.controls()) != 0 || len(f.receipts) != 0 {
		t.Fatal("absence without exact latest-process refusal authorized restoration", f)
	}
}

func TestManagerPreparationCancelledLateHealthyObservationCannotPublishReadiness(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := fakeManagerPreparation{frames: []managerPreparationFrame{{state: managerMap(44, 100, 200)}}}
	backend := f.backend()
	backend.observe = func(context.Context) (ceph.ManagerStatus, error) {
		cancel()
		return managerMap(44, 100, 200), nil
	}
	if err := prepareManagerFailoverWithBackend(ctx, []string{"a", "b"}, backend, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatal("late map published readiness after cancellation", err)
	}
	if len(f.controls()) != 0 || len(f.receipts) != 0 {
		t.Fatal("late observation triggered controls/receipts", f)
	}
}

func TestManagerPreparationParentCancellationAndChildDeadlineBoundObservations(t *testing.T) {
	for _, cancelled := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Background())
		if cancelled {
			cancel()
		}
		f := fakeManagerPreparation{frames: []managerPreparationFrame{{managerMap(44, 100, 200), map[string]string{"b": "native-refusal"}, nil}}}
		backend := f.backend()
		backend.wait = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		err := prepareManagerFailoverWithBackend(ctx, []string{"a", "b"}, backend, 20*time.Millisecond)
		cancel()
		want := context.DeadlineExceeded
		if cancelled {
			want = context.Canceled
		}
		if !errors.Is(err, want) || len(f.controls()) != 0 || cancelled && len(f.events) != 0 {
			t.Fatal("cancel/deadline lost or native controls used", cancelled, err, f)
		}
	}
}

// CI job 116165091788: MON b/c refused mgr.b's other client 15059 while the
// registered beacon client 5280 stayed in MgrMap. That is not a stale slot.
func TestManagerPreparationRetainsRegisteredSlotWhenMONsRefusedAnotherClient(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{
		{managerMap(44, 100, 200), map[string]string{"b": "native-refusal"}, map[string][]uint64{"b": {300, 301}}},
	}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err != nil {
		t.Fatal(err)
	}
	if f.index != 0 || len(f.controls()) != 0 || len(f.receipts) != 1 {
		t.Fatal("non-registered MonClient refusal blocked or mutated healthy slots", f)
	}
	receipt := f.receipts[0]
	if receipt.Daemon != "mgr.b" || !receipt.Registered || receipt.GID != 200 || receipt.Epoch != 44 || receipt.NativeRejection != "native-refusal" ||
		receipt.Action != managerActionOtherClient || !reflect.DeepEqual(receipt.RefusedGlobalIDs, []uint64{300, 301}) {
		t.Fatal("retained-slot receipt lost its attribution", receipt)
	}
}

func TestManagerPreparationUnattributedRegisteredRefusalStillFails(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{
		{managerMap(44, 100, 200), map[string]string{"b": "native-refusal"}, nil},
		{managerMap(44, 100, 200), map[string]string{"b": "native-refusal"}, nil},
	}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err == nil {
		t.Fatal("refusal without MON attribution admitted")
	}
	if len(f.controls()) != 0 || len(f.receipts) != 1 || f.receipts[0].Action != managerActionRegisteredRefusal || f.receipts[0].RefusedGlobalIDs != nil {
		t.Fatal("unattributed present refusal restarted or masked", f)
	}
}

// Ceph logs asynchronously, so MON attribution may trail the daemon line.
func TestManagerPreparationLateAttributionToAnotherClientReleasesBlock(t *testing.T) {
	f := fakeManagerPreparation{frames: []managerPreparationFrame{
		{managerMap(44, 100, 200), map[string]string{"b": "native-refusal"}, nil},
		{managerMap(44, 100, 200), map[string]string{"b": "native-refusal"}, map[string][]uint64{"b": {300}}},
	}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err != nil {
		t.Fatal(err)
	}
	if f.index != 1 || len(f.controls()) != 0 || len(f.receipts) != 2 || f.receipts[1].Action != managerActionOtherClient {
		t.Fatal("late attribution handling", f)
	}
}

func TestManagerPreparationLaterRegisteredRefusalBecomesStaleOnce(t *testing.T) {
	other := map[string][]uint64{"a": {300}}
	f := fakeManagerPreparation{frames: []managerPreparationFrame{
		{managerMap(44, 100, 0), map[string]string{"a": "first"}, other},
		{managerMap(44, 100, 0), map[string]string{"a": "first"}, other}, // Same evidence: no new receipt.
		{managerMap(45, 100, 200), map[string]string{"a": "second"}, map[string][]uint64{"a": {100, 300}}},
		{managerMap(46, 400, 200), map[string]string{"a": "second"}, map[string][]uint64{"a": {300}}}, // Stale stays stale
		{managerMap(46, 400, 200), map[string]string{"a": "second"}, map[string][]uint64{"a": {300}}}, // across a new GID.
		{managerMap(47, 0, 200), map[string]string{"a": "second"}, map[string][]uint64{"a": {100, 300}}},
		{managerMap(48, 500, 200), nil, nil},
	}}
	if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err != nil {
		t.Fatal(err)
	}
	actions := make([]string, 0, len(f.receipts))
	for _, receipt := range f.receipts {
		actions = append(actions, receipt.Action)
	}
	want := []string{managerActionOtherClient, managerActionRegisteredRefusal, managerActionRestoreMissing}
	if f.index != 6 || !reflect.DeepEqual(f.controls(), []string{"stop:a", "start:a"}) || !reflect.DeepEqual(actions, want) {
		t.Fatal("registered refusal after a retained slot did not take the once-only stale path", f.index, f.controls(), actions)
	}
	if f.receipts[2].NativeRejection != "second" || !reflect.DeepEqual(f.receipts[2].RefusedGlobalIDs, []uint64{100, 300}) {
		t.Fatal("restart receipt lost the stale evidence", f.receipts[2])
	}
}

func TestManagerPreparationRejectsInconsistentAttribution(t *testing.T) {
	for _, tc := range []struct {
		line    string
		refused []uint64
	}{{"", []uint64{300}}, {"native-refusal", []uint64{0}}} {
		f := fakeManagerPreparation{frames: []managerPreparationFrame{{managerMap(44, 100, 200), map[string]string{"b": tc.line}, map[string][]uint64{"b": tc.refused}}}}
		if err := prepareManagerFailoverWithBackend(context.Background(), []string{"a", "b"}, f.backend(), time.Second); err == nil || len(f.controls()) != 0 || len(f.receipts) != 0 {
			t.Fatal("inconsistent refusal attribution accepted", tc, err, f)
		}
	}
}

func TestInterpretManagerRefusalsKeepsLatestExactLineAndReclaimedIDs(t *testing.T) {
	const start = "2026-10-14T23:52:04.137+0000 7f663f410100  0 ceph version 20.2.4 (7f79373) tentacle (stable), process ceph-mgr, pid 1"
	const rejected = " monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"
	line := func(text string) ctdiagnostics.LogLine { return ctdiagnostics.LogLine{Text: text} }
	monitor := func(name string, status ctdiagnostics.LogStatus, refusals ...ctdiagnostics.MonitorRefusal) ctdiagnostics.MonitorRefusals {
		return ctdiagnostics.MonitorRefusals{LogSource: ctdiagnostics.LogSource{Role: "mon", Name: name, Status: status}, Refusals: refusals}
	}
	reclaim := func(id uint64) ctdiagnostics.MonitorRefusal {
		return ctdiagnostics.MonitorRefusal{Reason: "using bad ticket", GlobalID: id}
	}
	observed := func(status ctdiagnostics.LogStatus, refusals []ctdiagnostics.LogLine, monitors ...ctdiagnostics.MonitorRefusals) *ctdiagnostics.ManagerRefusals {
		return &ctdiagnostics.ManagerRefusals{LogSource: ctdiagnostics.LogSource{Role: "mgr", Name: "b", Status: status}, Start: line(start), Refusals: refusals, Monitors: monitors}
	}
	complete := ctdiagnostics.LogComplete
	got, err := interpretManagerRefusals(observed(complete,
		[]ctdiagnostics.LogLine{line("first" + rejected), line("last" + rejected), line("2026 7f -1 monclient: get_monmap_and_config failed: (13) Permission denied")},
		monitor("a", complete), monitor("b", complete, reclaim(15059), ctdiagnostics.MonitorRefusal{Reason: "unexpected key"}), monitor("c", complete, reclaim(15059), reclaim(200))), false)
	if err != nil || got.Line != "last"+rejected || got.Start != start || !reflect.DeepEqual(got.Refused, []uint64{200, 15059}) {
		t.Fatal("latest exact refusal and MON reclaim union", got, err)
	}
	// Without a -13 line only a scanAlways read needs the MON evidence.
	if got, err := interpretManagerRefusals(observed(complete, nil, monitor("a", ctdiagnostics.LogTruncated)), false); err != nil || got.Line != "" || got.Refused != nil || got.Start != start {
		t.Fatal("unrefused process judged on MON evidence", got, err)
	}
	if got, err := interpretManagerRefusals(observed(complete, nil, monitor("a", complete, reclaim(7))), true); err != nil || got.Line != "" || !reflect.DeepEqual(got.Refused, []uint64{7}) {
		t.Fatal("scanAlways MON attribution", got, err)
	}
	if got, err := interpretManagerRefusals(observed(complete, nil, monitor("a", complete)), true); err != nil || got.Refused != nil {
		t.Fatal("no attributed reclaim must stay nil in the receipt", got, err)
	}
	refused := []ctdiagnostics.LogLine{line("last" + rejected)}
	for name, tc := range map[string]struct {
		observed   *ctdiagnostics.ManagerRefusals
		scanAlways bool
		want       string
	}{
		"no observation":                   {nil, true, "no native MGR refusal observation"},
		"MGR log changed":                  {observed(ctdiagnostics.LogChanged, nil, monitor("a", complete)), false, "changed"},
		"MGR log truncated":                {observed(ctdiagnostics.LogTruncated, nil, monitor("a", complete)), false, "truncated"},
		"refusal without process start":    {observed(ctdiagnostics.LogStartNotFound, refused, monitor("a", complete)), false, "start-not-found"},
		"scanAlways without process start": {observed(ctdiagnostics.LogStartNotFound, nil, monitor("a", complete)), true, "start-not-found"},
		"no MON evidence":                  {observed(complete, refused), false, "no owned MON logs"},
		"truncated MON log":                {observed(complete, refused, monitor("a", complete), monitor("c", ctdiagnostics.LogTruncated)), false, "mon.c"},
		"MON log without MGR start":        {observed(complete, nil, monitor("a", ctdiagnostics.LogStartNotFound)), true, "mon.a"},
	} {
		if got, err := interpretManagerRefusals(tc.observed, tc.scanAlways); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal(name, "incomplete refusal evidence accepted", got, err)
		}
	}
}

// Reef names the methods of both sides instead of the error. The two texts are
// the refusal of the same credentials.
func TestManagerRefusalOfReef(t *testing.T) {
	start := ctdiagnostics.LogLine{Time: time.Date(2026, 12, 30, 1, 17, 0, 0, time.UTC), Text: "ceph version 18.2.7 (6b0e988) reef (stable), process ceph-mgr, pid 7"}
	const (
		head    = "2026-12-30T01:17:27.801+0000 7f663f410100 -1 monclient(hunting): handle_auth_bad_method "
		refused = head + "server allowed_methods [2] but i only support [2]"
		denied  = head + "failed to auth with my available methods: (13) Permission denied"
	)
	line := func(text string) ctdiagnostics.LogLine {
		return ctdiagnostics.LogLine{Time: start.Time.Add(time.Second), Text: text}
	}
	observe := func(refusals ...ctdiagnostics.LogLine) *ctdiagnostics.ManagerRefusals {
		return &ctdiagnostics.ManagerRefusals{
			LogSource: ctdiagnostics.LogSource{Role: "mgr", Name: "b", Status: ctdiagnostics.LogComplete}, Start: start, Refusals: refusals,
			Monitors: []ctdiagnostics.MonitorRefusals{{LogSource: ctdiagnostics.LogSource{Role: "mon", Name: "a", Status: ctdiagnostics.LogComplete},
				Refusals: []ctdiagnostics.MonitorRefusal{{Reason: "using bad ticket", GlobalID: 4239}}}},
		}
	}
	process := func(status ctdiagnostics.LogStatus, texts ...string) *ctdiagnostics.ProcessLog {
		read := &ctdiagnostics.ProcessLog{LogSource: ctdiagnostics.LogSource{Status: status}, Start: start, Lines: []ctdiagnostics.LogLine{start}}
		for _, text := range texts {
			read.Lines = append(read.Lines, line(text))
		}
		return read
	}
	replaced := process(ctdiagnostics.LogComplete, refused)
	replaced.Start.Time = start.Time.Add(-time.Minute)
	for name, tc := range map[string]struct {
		observed *ctdiagnostics.ManagerRefusals
		process  *ctdiagnostics.ProcessLog
		want     string
	}{
		"the text since Squid":        {observe(line(denied)), nil, denied},
		"the text of Reef":            {observe(), process(ctdiagnostics.LogComplete, "other", refused, "other"), refused},
		"several methods, one common": {observe(), process(ctdiagnostics.LogComplete, head+"server allowed_methods [1,2] but i only support [2,4]"), head + "server allowed_methods [1,2] but i only support [2,4]"},
		"no common method":            {observe(), process(ctdiagnostics.LogComplete, head+"server allowed_methods [2] but i only support [1]"), ""},
		"digits in common":            {observe(), process(ctdiagnostics.LogComplete, head+"server allowed_methods [2] but i only support [12,22]"), ""},
		"no method":                   {observe(), process(ctdiagnostics.LogComplete, head+"server allowed_methods [] but i only support []"), ""},
		"a quoted line":               {observe(), process(ctdiagnostics.LogComplete, "2026-12-30T01:17:28.000+0000 7f663f410100  0 log_channel(cluster) log [DBG] : "+refused), ""},
		"the process before":          {observe(), replaced, ""},
	} {
		addMethodRefusals(tc.observed, tc.process)
		got, err := interpretManagerRefusals(tc.observed, false)
		if err != nil || got.Line != tc.want || (tc.want != "") != slices.Equal(got.Refused, []uint64{4239}) {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
	truncated := observe()
	addMethodRefusals(truncated, process(ctdiagnostics.LogTruncated, refused))
	if got, err := interpretManagerRefusals(truncated, false); err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Error("a truncated log was judged:", got, err)
	}
}

// dockerLogFrame is one frame of a multiplexed Docker log.
func dockerLogFrame(stream byte, text string) string {
	return string(binary.BigEndian.AppendUint32([]byte{stream, 0, 0, 0}, uint32(len(text)))) + text
}

// failOnceReader returns err from its first read and then EOF.
type failOnceReader struct{ err error }

func (r *failOnceReader) Read([]byte) (int, error) {
	err := r.err
	r.err = io.EOF
	return 0, err
}

func TestTruncatedMonitorRefusalsAreReadFromTheCompleteLog(t *testing.T) {
	const (
		start    = "2026-12-27T03:18:40.100+0000 7f663f410100  0 ceph version 20.2.6 (9303734) tentacle (stable), process ceph-mgr, pid 1"
		rejected = "2026-12-27T03:18:41.000+0000 7f663f410100  0 monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"
	)
	since := time.Date(2026, 12, 27, 3, 18, 40, 100_900_000, time.UTC)
	// Docker records an entry at its own time, not at the one it prints.
	entry := func(docker time.Duration, printed, text string) string {
		return dockerLogFrame(2, since.Add(docker).Format(time.RFC3339Nano)+" 2026-12-27T03:18:"+printed+"+0000 7a1b2c3d4e5f  0 "+text)
	}
	reclaim := func(entity, id string) string {
		return "cephx server " + entity + ":  attempt to reclaim global_id " + id + " using bad ticket\n"
	}
	// A command may quote a refusal. Docker splits a long line into frames
	// with a time each, and stdout may come between them.
	command := entry(time.Millisecond, "40.101", "mon.a@0(leader) e3 handle_command mon_command({"+strings.Repeat(" ", 16<<10)) +
		dockerLogFrame(1, since.Add(time.Millisecond).Format(time.RFC3339Nano)+" stdout\n") +
		strings.Repeat(entry(time.Millisecond, "40.101", strings.Repeat(" ", 16<<10)), 16) +
		entry(time.Millisecond, "40.101", reclaim("mgr.b", "500"))
	log := entry(-800*time.Microsecond, "40.100", reclaim("mgr.b", "100")) + // same printed time as the start, before it
		entry(-time.Nanosecond, "40.200", reclaim("mgr.b", "101")) + // printed after the start, recorded before it
		entry(0, "40.100", reclaim("mgr.b", "200")) +
		command +
		entry(2*time.Millisecond, "39.900", reclaim("mgr.b", "201")) + // recorded late
		entry(3*time.Millisecond, "40.950", reclaim("mgr.a", "300"))

	observe := func() *ctdiagnostics.ManagerRefusals {
		source := func(name string, status ctdiagnostics.LogStatus) ctdiagnostics.LogSource {
			return ctdiagnostics.LogSource{Role: "mon", Name: name, ContainerID: "id-" + name, Since: since, Status: status}
		}
		return &ctdiagnostics.ManagerRefusals{
			LogSource: ctdiagnostics.LogSource{Role: "mgr", Name: "b", Since: since, Status: ctdiagnostics.LogComplete},
			Start:     ctdiagnostics.LogLine{Time: since, Text: start}, Refusals: []ctdiagnostics.LogLine{{Text: rejected}},
			Monitors: []ctdiagnostics.MonitorRefusals{
				{LogSource: source("a", ctdiagnostics.LogTruncated)},
				{LogSource: source("c", ctdiagnostics.LogComplete), Refusals: []ctdiagnostics.MonitorRefusal{{GlobalID: 400}}},
			},
		}
	}
	complete := func(observed *ctdiagnostics.ManagerRefusals, r io.Reader) error {
		return completeMonitorRefusals(t.Context(), observed, func(_ context.Context, id string, from time.Time) (io.ReadCloser, error) {
			// Only the truncated MON is read again, in the provider's window.
			if id != "id-a" || !from.Equal(since) {
				t.Fatal("unexpected log read", id, from)
			}
			return io.NopCloser(r), nil
		})
	}
	observed := observe()
	if err := complete(observed, strings.NewReader(log)); err != nil {
		t.Fatal(err)
	}
	if got, err := interpretManagerRefusals(observed, false); err != nil || got.Line != rejected || !reflect.DeepEqual(got.Refused, []uint64{200, 201, 400}) {
		t.Fatal("refusals of the process window", got, err)
	}

	// Evidence that is not read to its end, or whose window is unknown, stays
	// incomplete. The read error comes once, after the last bytes or together
	// with them; the latter fill an exact-count read at a whole frame or header.
	oversized := dockerLogFrame(2, since.Format(time.RFC3339Nano)+" "+strings.Repeat("x", 100_000)+"\n")
	for name, log := range map[string]string{
		"short line":            log + entry(0, "40.990", "cephx server mgr.b:"),
		"short frame":           log + entry(0, "40.990", reclaim("mgr.b", "600"))[:60],
		"oversized line":        log + oversized[:70_000],
		"header":                log + "\x02\x00",
		"no byte":               "",
		"whole frame":           log,
		"whole oversized frame": log + oversized,
		"whole header":          log + oversized[:8],
		"empty frame":           log + dockerLogFrame(2, ""),
	} {
		for delivery, wrap := range map[string]func(io.Reader) io.Reader{
			"after": func(r io.Reader) io.Reader { return r },
			"with":  iotest.DataErrReader,
		} {
			observed := observe()
			if err := complete(observed, wrap(io.MultiReader(strings.NewReader(log), &failOnceReader{err: io.ErrUnexpectedEOF}))); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Error("read failure", delivery, name, err)
			}
			if observed.Monitors[0].Status != ctdiagnostics.LogTruncated {
				t.Error("the window is no longer truncated after a read failure", delivery, name)
			}
			if _, err := interpretManagerRefusals(observed, false); err == nil || !strings.Contains(err.Error(), "mon.a") {
				t.Error("incomplete refusal evidence accepted after a read failure", delivery, name, err)
			}
		}
	}
	for name, log := range map[string]string{
		"cut frame":      log[:len(log)-1],
		"no Docker time": log + dockerLogFrame(2, reclaim("mgr.b", "600")),
		"daemon error":   log + dockerLogFrame(3, "error from the log driver"),
	} {
		if observed := observe(); complete(observed, strings.NewReader(log)) == nil || observed.Monitors[0].Status != ctdiagnostics.LogTruncated {
			t.Error("accepted a log with", name)
		}
	}
	// The first entry alone ends at a frame, but the log does not end there.
	bound := int64(len(entry(-800*time.Microsecond, "40.100", reclaim("mgr.b", "100"))))
	err := scanContainerLog(t.Context(), containerLogFrom(&containerLogFake{Reader: strings.NewReader(log)}), bound, func(r io.Reader) error {
		_, err := scanMonitorReclaims(r, "mgr.b", since)
		return err
	})
	if !errors.Is(err, errContainerLogExceedsBound) {
		t.Error("log beyond its bound", err)
	}
	for _, at := range []time.Time{{}, since.Add(-time.Second)} {
		observed := observe()
		observed.Monitors[0].Since = at
		if complete(observed, strings.NewReader(log)) == nil {
			t.Error("accepted a window from", at)
		}
	}
}
