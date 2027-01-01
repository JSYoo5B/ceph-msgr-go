package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// The control service-map-report-freeze keeps the active MGR's next
// ServiceMap from reaching the MONs while every MGR keeps serving clients,
// for the failure-report control of the ServiceMap lifecycle cell.
//
// In the pinned ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc the active
// MGR sends its pending ServiceMap to the MONs only in send_report, which its
// tick calls every mgr_tick_period before scheduling the next tick with the
// period read at that time; src/mgr/MgrStandby.cc sends beacons on the same
// period. "on" sets each MGR's mgr_tick_period to serviceMapFreezeTick, so
// once the tick already scheduled has run (within the former period) no
// report or beacon is sent, and sets each running MON's mon_mgr_beacon_grace
// to serviceMapFreezeGrace, so src/mon/MgrMonitor.cc does not fail the
// silent MGRs meanwhile. The MGRs' MON sessions, authentication and
// rotating keys are left alone, so a client still connects to the active MGR
// and `service dump` still answers from its copy of the MONs' map. Each send
// of a report also writes the MGR's cluster-log line "pgmap v<N>" at its
// default debug level, so the MGR's log shows when reports stopped.
//
// `service dump` answers from the MGR's received map, the last one a MON
// published, so it cannot show a daemon registered during the freeze.
// "pending" reads `service status` instead, which the active MGR answers
// from its pending ServiceMap (DaemonServer.cc handle_command): the daemons
// whose registration (MMgrOpen) it holds but has not reported. It names the
// owned ceph-msgr daemons only; the MGR does not show their GIDs there.
//
// Each change goes through the daemon's admin socket, which does not use the
// Messenger; it is runtime-only and never written to the MON configuration
// database. "off" unsets both options on every daemon it can reach and reads
// them back. A tick already scheduled for serviceMapFreezeTick stays
// scheduled, so the requesting test restarts the MGRs afterwards.

const (
	serviceMapFreezeReceipt = "service-map-report-freeze.json"
	serviceMapFreezeTick    = "3600"
	// serviceMapFreezeGrace, in seconds, has two bounds. It must outlast the
	// freeze: the test reads its last evidence about 80 seconds after the
	// freeze began, or 140 if holder B takes the whole minute that it has to
	// register. And before Squid the host must have been up for longer (see
	// serviceMapFreezeNeedsUptime), so 15 minutes would fail on a new CI runner.
	serviceMapFreezeGrace = "180"
)

// serviceMapFreezeDaemon is the change of one option on one daemon: its
// value before, the value set or unset, and the value read back.
type serviceMapFreezeDaemon struct {
	Daemon   string             `json:"daemon"`
	Option   string             `json:"option"`
	Before   string             `json:"before"`
	Set      string             `json:"set"`
	Readback string             `json:"readback"`
	Error    string             `json:"error,omitempty"`
	Interval serviceMapInterval `json:"interval"`
}

// serviceMapFreezeReceiptV1 is the control's public receipt.
type serviceMapFreezeReceiptV1 struct {
	Token   string                   `json:"token"`
	Action  string                   `json:"action"`
	Daemons []serviceMapFreezeDaemon `json:"daemons"`
	Pending *serviceMapFreezePending `json:"pending,omitempty"`
	Error   string                   `json:"error,omitempty"`
}

// serviceMapFreezePending is the "pending" read: the ceph-msgr daemons of
// the active MGR's pending ServiceMap.
type serviceMapFreezePending struct {
	Daemons  []string           `json:"daemons"`
	Error    string             `json:"error,omitempty"`
	Interval serviceMapInterval `json:"interval"`
}

// decodeServiceMapFreezePending reads a `service status --format json`
// answer: an object of services, each an object of daemons.
func decodeServiceMapFreezePending(data []byte, err error) ([]string, error) {
	if err != nil {
		return nil, err
	}
	var native map[string]map[string]json.RawMessage
	if err := json.Unmarshal(data, &native); err != nil || native == nil {
		return nil, fmt.Errorf("decode service status: %v", err)
	}
	daemons := []string{}
	for name := range native["ceph-msgr"] {
		daemons = append(daemons, name)
	}
	slices.Sort(daemons)
	return daemons, nil
}

// decodeServiceMapFreezeOption reads an admin socket `config get <option>`
// answer.
func decodeServiceMapFreezeOption(option string, data []byte, err error) (string, error) {
	if err != nil {
		return "", err
	}
	var native map[string]string
	if err := json.Unmarshal(data, &native); err != nil {
		return "", fmt.Errorf("decode config get: %w", err)
	}
	value, ok := native[option]
	if !ok {
		return "", fmt.Errorf("config get without %s", option)
	}
	return value, nil
}

type serviceMapFreezeSocket func(ctx context.Context, args ...string) ([]byte, error)

// serviceMapFreezeChange sets (or, with value "", unsets) one option over
// one daemon's admin socket and reads it back before and after.
func serviceMapFreezeChange(ctx context.Context, daemon, option, value string, socket serviceMapFreezeSocket) serviceMapFreezeDaemon {
	d := serviceMapFreezeDaemon{Daemon: daemon, Option: option, Set: value}
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	get := func() (string, error) {
		data, err := socket(call, "config", "get", option)
		return decodeServiceMapFreezeOption(option, data, err)
	}
	started := time.Now()
	before, err := get()
	d.Before = before
	if err == nil {
		if value == "" {
			d.Set = "(unset)"
			_, err = socket(call, "config", "unset", option)
		} else {
			_, err = socket(call, "config", "set", option, value)
		}
	}
	if err == nil {
		d.Readback, err = get()
	}
	if err != nil {
		d.Error = err.Error()
	}
	d.Interval = observeInterval(started)
	return d
}

// serviceMapFreezeNeedsUptime reports whether the MONs of a release drop every MGR
// while their host has been up for less than the grace. src/mon/MgrMonitor.cc tick
// subtracts the grace from a monotonic clock that starts with the host. Up to Reef
// that clock is unsigned (src/common/ceph_time.h coarse_mono_clock), so the result
// wraps around and every beacon looks too old. From Squid on it is signed.
func serviceMapFreezeNeedsUptime(release cephRelease) bool { return release.Number < 19 }

// serviceMapFreezeClock prints the clock that the MONs subtract the grace from.
// Unlike /proc/uptime it leaves out the time that the host was suspended.
var serviceMapFreezeClock = []string{"python3", "-c", "import time; print(time.clock_gettime(time.CLOCK_MONOTONIC))"}

// serviceMapFreezeHostAge refuses a host whose clock, as serviceMapFreezeClock
// printed it, has not passed the grace.
func serviceMapFreezeHostAge(clock string) error {
	uptime, err := time.ParseDuration(strings.TrimSpace(clock) + "s")
	if err != nil {
		return fmt.Errorf("read the uptime of the MONs' host: %w", err)
	}
	grace, err := time.ParseDuration(serviceMapFreezeGrace + "s")
	if err != nil {
		return err
	}
	if uptime <= grace {
		return fmt.Errorf("the MONs' host has been up for %s, but a mon_mgr_beacon_grace of %s needs a longer uptime: the MONs would drop every MGR",
			uptime.Round(time.Second), grace)
	}
	return nil
}

// serviceMapFreezeHostClock reads the clock in the first MON that answers. The
// MONs share one kernel, and one of them may be stopped.
func serviceMapFreezeHostClock(ctx context.Context, mons []*ceph.MonitorContainer) (string, error) {
	errs := []error{errors.New("no MON answered with the uptime of its host")}
	for _, mon := range mons {
		call, cancel := context.WithTimeout(ctx, 15*time.Second)
		code, stream, err := mon.Exec(call, serviceMapFreezeClock, tcexec.Multiplexed())
		var data []byte
		if err == nil {
			data, err = io.ReadAll(io.LimitReader(stream, 4096))
		}
		cancel()
		if err == nil && code == 0 {
			return string(data), nil
		}
		errs = append(errs, fmt.Errorf("mon.%s: exit=%d: %v", mon.DaemonName, code, err))
	}
	return "", errors.Join(errs...)
}

// serviceMapReportFreezeControl answers "<id> <token> <on|off|pending>". A
// change it cannot make on a daemon, such as on a stopped MON, or a pending
// read that fails is still answered, with that error; only a malformed
// request fails the control. "on" changes nothing where the MONs would drop the
// MGRs, and answers with the error of serviceMapFreezeHostAge.
func (c *fixtureCluster) serviceMapReportFreezeControl(ctx context.Context, out string, fields []string) error {
	if len(fields) != 3 || !serviceMapBindingToken.MatchString(fields[1]) || !slices.Contains([]string{"on", "off", "pending"}, fields[2]) {
		return errors.New("invalid ServiceMap report freeze request")
	}
	if fields[2] == "pending" {
		started := time.Now()
		data, err := c.serviceMapLifecycleCommand(ctx, "report freeze pending read", "service", "status", "--format", "json")
		pending := &serviceMapFreezePending{Daemons: []string{}}
		if daemons, err := decodeServiceMapFreezePending(data, err); err != nil {
			pending.Error = err.Error()
		} else {
			pending.Daemons = daemons
		}
		pending.Interval = observeInterval(started)
		return writeServiceMapFreezeReceipt(out, serviceMapFreezeReceiptV1{Token: fields[1], Action: fields[2], Daemons: []serviceMapFreezeDaemon{}, Pending: pending})
	}
	tick, grace := serviceMapFreezeTick, serviceMapFreezeGrace
	if fields[2] == "off" {
		tick, grace = "", ""
	}
	r := serviceMapFreezeReceiptV1{Token: fields[1], Action: fields[2], Daemons: []serviceMapFreezeDaemon{}}
	var errs []error
	mons, err := c.cluster.Monitors(ctx)
	if err == nil && fields[2] == "on" && serviceMapFreezeNeedsUptime(c.profile.release()) {
		var clock string
		if clock, err = serviceMapFreezeHostClock(ctx, mons); err == nil {
			err = serviceMapFreezeHostAge(clock)
		}
		if err != nil {
			r.Error = err.Error()
			return writeServiceMapFreezeReceipt(out, r)
		}
	}
	// The MONs first: a MGR that stops beaconing must not be failed.
	if err != nil {
		errs = append(errs, err)
	} else {
		for _, mon := range mons {
			r.Daemons = append(r.Daemons, serviceMapFreezeChange(ctx, "mon."+mon.DaemonName, "mon_mgr_beacon_grace", grace, mon.AdminSocket))
		}
	}
	if fields[2] == "on" {
		if err == nil {
			err = serviceMapGraceConfirmed(r.Daemons, func(i int) (bool, error) {
				call, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				state, err := mons[i].State(call)
				return state != nil && !state.Running && state.Status == "exited", err
			})
		}
		if err != nil {
			r.Error = fmt.Errorf("MGR beacons unchanged: %w", err).Error()
			return writeServiceMapFreezeReceipt(out, r)
		}
	}
	if managers, err := c.cluster.Managers(ctx); err != nil {
		errs = append(errs, err)
	} else {
		for _, mgr := range managers {
			r.Daemons = append(r.Daemons, serviceMapFreezeChange(ctx, "mgr."+mgr.DaemonName, "mgr_tick_period", tick, mgr.AdminSocket))
		}
	}
	if err := errors.Join(errs...); err != nil {
		r.Error = err.Error()
	}
	return writeServiceMapFreezeReceipt(out, r)
}

// The failure-report scenario stops one MON before freezing reports.
// A socket error alone cannot establish that a MON is stopped. Require
// independent confirmation of its exit and grace readback on a majority.
func serviceMapGraceConfirmed(changes []serviceMapFreezeDaemon, exited func(int) (bool, error)) error {
	confirmed := 0
	for i, d := range changes {
		if d.Error != "" {
			stopped, err := exited(i)
			if err != nil {
				return fmt.Errorf("inspect %s after grace failure: %w", d.Daemon, err)
			}
			if stopped {
				continue
			}
			return fmt.Errorf("%s grace change failed: %s", d.Daemon, d.Error)
		}
		if d.Readback != serviceMapFreezeGrace {
			return fmt.Errorf("%s grace readback %q, want %s", d.Daemon, d.Readback, serviceMapFreezeGrace)
		}
		confirmed++
	}
	if confirmed <= len(changes)/2 || len(changes)-confirmed > 1 {
		return fmt.Errorf("confirmed grace on %d of %d MONs", confirmed, len(changes))
	}
	return nil
}

func writeServiceMapFreezeReceipt(out string, r serviceMapFreezeReceiptV1) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return publishAckData(out, serviceMapFreezeReceipt, data)
}

var _ = defineRequestControl("service-map-report-freeze", controlAfterRanked, (*fixtureCluster).serviceMapReportFreezeControl)

var _ = collectDiagnosticFiles("service-map-report-freeze.json")
