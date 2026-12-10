package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// The control service-map-report-freeze keeps the active MGR's next
// ServiceMap from reaching the MONs while every MGR keeps serving clients,
// for the failure-report control of the ServiceMap lifecycle cell
// (client/control/integration_service_map_failure_report_test.go).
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
	serviceMapFreezeGrace   = "900"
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

// serviceMapReportFreezeControl answers "<id> <token> <on|off|pending>". A
// change it cannot make on a daemon, such as on a stopped MON, or a pending
// read that fails is still answered, with that error; only a malformed
// request fails the control.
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
	// The MONs first: a MGR that stops beaconing must not be failed.
	if mons, err := c.cluster.Monitors(ctx); err != nil {
		errs = append(errs, err)
	} else {
		for _, mon := range mons {
			r.Daemons = append(r.Daemons, serviceMapFreezeChange(ctx, "mon."+mon.DaemonName, "mon_mgr_beacon_grace", grace, mon.AdminSocket))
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

func writeServiceMapFreezeReceipt(out string, r serviceMapFreezeReceiptV1) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, serviceMapFreezeReceipt+".tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, serviceMapFreezeReceipt))
}

var _ = defineRequestControl("service-map-report-freeze", controlAfterRanked, (*fixtureCluster).serviceMapReportFreezeControl)

var _ = collectDiagnosticFiles("service-map-report-freeze.json")
