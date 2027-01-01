package control_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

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
			var m serviceLifecycleMonitor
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
				m.ServiceMap.Holders = append(m.ServiceMap.Holders, serviceLifecycleDaemon{"holder-a"})
				m.Sessions = append(m.Sessions, serviceLifecycleSession{"client.test", 4410, true})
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
			n.Logs = append(n.Logs, serviceLifecycleLog{Daemon: daemon, Lines: logs[daemon]})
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
