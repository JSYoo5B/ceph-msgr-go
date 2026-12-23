package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

func (c *fixtureCluster) daemon(ctx context.Context, kind, name string) (testcontainers.Container, error) {
	if kind == "mon" {
		monitors, err := c.cluster.Monitors(ctx)
		if err != nil {
			return nil, err
		}
		for _, d := range monitors {
			if d.DaemonName == name {
				return d.Container, nil
			}
		}
	}
	if kind == "osd" {
		osds, err := c.cluster.OSDs(ctx)
		if err != nil {
			return nil, err
		}
		for _, d := range osds {
			if strconv.Itoa(d.ID) == name {
				return d.Container, nil
			}
		}
	}
	if kind == "mgr" {
		managers, err := c.cluster.Managers(ctx)
		if err != nil {
			return nil, err
		}
		for _, d := range managers {
			if d.DaemonName == name {
				return d.Container, nil
			}
		}
	}
	if kind == "mds" {
		for _, fs := range cephfs.Filesystems(c.cluster) {
			for _, d := range fs.MDSs() {
				if d != nil && d.Container != nil && d.DaemonName == name {
					return d.Container, nil
				}
			}
		}
	}
	return nil, errors.New("fixture daemon not found")
}

// daemonControlKinds are the daemon kinds a stop, start or kill request, or
// a pause lease, may name.
var daemonControlKinds = []string{"mon", "mgr", "osd", "mds"}

// daemonControlAdmitted is the closed admission of the daemon controls. MON,
// MGR and OSD keep every action, with kill restricted further below. An MDS
// may only be stopped, and only in the public MDS command acceptance, whose
// last step sends commands to its stopped daemon; no profile restarts,
// pauses or kills an MDS through this control.
func (p profile) daemonControlAdmitted(kind, action string) bool {
	if kind != "mds" {
		return kind == "mon" || kind == "mgr" || kind == "osd"
	}
	return action == "stop" && p.mdsCommands && p.mdsFresh && !p.admits(capMDSAppliedCommand)
}

// controlDaemonRequests serves the stop, start and kill requests of the
// daemons: per kind, every pending request of the three actions, in
// request-ID order, from one snapshot of the directory. A pause is a lease
// and has its own loop.
func (c *fixtureCluster) controlDaemonRequests(ctx context.Context, out string) error {
	for _, kind := range daemonControlKinds {
		// The pending requests of the three actions of a kind run in
		// request-ID order, the order of their publication: a start that a
		// cleanup published after a kill or stop whose wait the test
		// abandoned runs after it, never before. The three names are read
		// in one snapshot (scanRequests), so a stop and its start published
		// while the directory is read are served both in order, or neither
		// in this poll.
		actions := map[string]string{"stop-" + kind: "stop", "start-" + kind: "start", "kill-" + kind: "kill"}
		pending, err := pendingRequests(out, slices.Sorted(maps.Keys(actions))...)
		if err != nil {
			return err
		}
		for _, r := range pending {
			action := actions[r.name]
			fields, err := claim(out, r)
			if err != nil {
				return err
			}
			if len(fields) != 2 {
				return errors.New("invalid daemon control request")
			}
			if !c.profile.daemonControlAdmitted(kind, action) {
				return errors.New("MDS daemon control is restricted to stopping the owned daemon of the public MDS command acceptance")
			}
			if err = c.runDaemonAction(ctx, out, kind, action, fields[1]); err != nil {
				return err
			}
			if err = publishAck(out, kind+"-"+action+"."+fields[0]); err != nil {
				return err
			}
		}
	}
	return nil
}

// runDaemonAction runs one stop, start or kill of daemon kind.name, the
// lookup included, bounded by fixtureStartupTimeout. The control loop serves
// every control one request at a time, so an unbounded Docker call would
// hold the undo request of every other control behind it.
func (c *fixtureCluster) runDaemonAction(ctx context.Context, out, kind, action, name string) error {
	return boundedControl(ctx, func(ctx context.Context) error {
		daemon, err := c.daemon(ctx, kind, name)
		if err != nil {
			return err
		}
		return c.applyDaemonAction(ctx, out, kind, action, name, daemon, dockerKill)
	})
}

// boundedControl gives one Docker operation its own
// deadline. Cleanup can use a fresh context after a failed request.
func boundedControl(ctx context.Context, operation func(context.Context) error) error {
	call, cancel := context.WithTimeout(ctx, fixtureStartupTimeout)
	defer cancel()
	if err := call.Err(); err != nil {
		return err
	}
	return operation(call)
}

func (c *fixtureCluster) applyDaemonAction(ctx context.Context, out, kind, action, name string, daemon testcontainers.Container, kill func(string) func(context.Context) error) error {
	var err error
	key := kind + "." + name
	switch action {
	case "kill":
		if !c.profile.forcedKillAdmitted(kind) {
			return errors.New("forced crash is restricted to disposable OSDs and the selected MON forced-kill cells")
		}
		// Docker stop sends SIGTERM first even with a zero timeout,
		// and an OSD with osd_fast_shutdown may then exit 0 before the
		// SIGKILL; a MON would shut down in order. Send SIGKILL itself
		// so the 137 receipt holds.
		var state *container.State
		state, err = forceKill(ctx, kill(daemon.GetContainerID()), daemon.State, forcedKillTimeout)
		if err == nil {
			data, encodeErr := json.Marshal(map[string]any{"daemon": key, "id": daemon.GetContainerID(), "exit_code": state.ExitCode, "oom_killed": state.OOMKilled})
			if encodeErr != nil {
				return encodeErr
			}
			if err = os.WriteFile(filepath.Join(out, kind+"-crash-state.json"), data, 0644); err != nil {
				return err
			}
		}
	case "stop":
		err = daemon.Stop(ctx, nil)
	case "start":
		err = daemon.Start(ctx)
	}
	return err
}

var _ = defineControl("daemon", frozenControlRank(18), (*fixtureCluster).controlDaemonRequests)
