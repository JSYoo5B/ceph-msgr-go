package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// States of one native observation of a standby MGR that the native MGR
// preparation acceptance paused past its ordinary AUTH ticket and resumed.
// paused is the MgrMap GID of the beacon MonClient before the pause; Refused
// are the global IDs the owned MONs refused to reclaim for that daemon's
// latest process (nativeManagerRefusal).
const (
	// The latest process logged no MonClient -13 line.
	managerPauseUnrefused = "unrefused"
	// It logged one, but no owned MON has attributed a refused global ID yet.
	managerPauseUnattributed = "unattributed"
	// The MONs refused only global IDs other than the paused beacon client's:
	// a module MonClient lost its session and the registered slot is live.
	managerPauseOtherClient = "other-client-refused"
	// The MgrMap lists a different GID: the daemon re-registered as a new
	// process or client, so no stale paused slot remains to observe.
	managerPauseRespawned = "respawned"
	// The MgrMap lists the paused GID, which the MONs refused to reclaim. The
	// beacon client is hunting and can never beacon again, so MgrMonitor drops
	// the slot once its last beacon is older than mon_mgr_beacon_grace.
	managerPauseRegisteredStale = "registered-stale"
	// The MgrMap no longer lists the daemon and the MONs refused the paused
	// GID: the missing-daemon restoration branch is established.
	managerPauseMissingRefused = "missing-refused"
)

// classifyManagerPause names one observation. gid is the daemon's MgrMap GID
// (0 when absent).
func classifyManagerPause(paused, gid uint64, refusal managerRefusal) string {
	switch {
	case gid != 0 && gid != paused:
		return managerPauseRespawned
	case refusal.Line == "":
		return managerPauseUnrefused
	case len(refusal.Refused) == 0:
		return managerPauseUnattributed
	case !slices.Contains(refusal.Refused, paused):
		return managerPauseOtherClient
	case gid == paused:
		return managerPauseRegisteredStale
	default:
		return managerPauseMissingRefused
	}
}

// managerBeaconExpiry bounds how long the MgrMap can keep a registered
// standby whose beacon client stopped beaconing, from the MON options that
// decide it (largest value across the owned MONs, in seconds). In the pinned
// ceph/ceph/blob/v20.2.4/src/mon/MgrMonitor.cc, prepare_beacon (474-615)
// stamps last_beacon with the leader's receipt time and registers an unknown
// GID as a new standby; tick (740-799) drops every standby whose last beacon
// is older than mon_mgr_beacon_grace and proposes the drop at once (846-847).
// The leader runs that tick every mon_tick_interval
// (ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc:5997-6003). A proposal that
// finds Paxos busy waits behind the in-flight commit; paxos_propose_interval
// is the allowance for that one commit.
type managerBeaconExpiry struct {
	Grace   float64 `json:"mon_mgr_beacon_grace"`
	Tick    float64 `json:"mon_tick_interval"`
	Propose float64 `json:"paxos_propose_interval"`
	Bound   float64 `json:"bound_seconds"`
}

var managerBeaconExpiryOptions = []string{"mon_mgr_beacon_grace", "mon_tick_interval", "paxos_propose_interval"}

// parseConfigGetSeconds reads one admin-socket `config get <option>` reply.
// Pinned ceph/ceph/blob/v20.2.4/src/common/options.cc:31-58 prints a secs
// option as its integer count and a float option in fixed notation.
func parseConfigGetSeconds(data []byte, option string) (float64, error) {
	var reply map[string]string
	if err := json.Unmarshal(data, &reply); err != nil || len(reply) != 1 {
		return 0, fmt.Errorf("invalid native config get reply for %s", option)
	}
	value, ok := reply[option]
	if !ok {
		return 0, fmt.Errorf("native config get reply lacks %s", option)
	}
	seconds, err := strconv.ParseFloat(value, 64)
	if err != nil || seconds <= 0 || seconds > 3600 {
		return 0, fmt.Errorf("invalid native %s %q", option, value)
	}
	return seconds, nil
}

// newManagerBeaconExpiry combines per-MON option values (one map per MON).
func newManagerBeaconExpiry(monitors []map[string]float64) (managerBeaconExpiry, error) {
	if len(monitors) == 0 {
		return managerBeaconExpiry{}, errors.New("no owned MON options for the MGR beacon expiry bound")
	}
	var e managerBeaconExpiry
	for _, values := range monitors {
		for _, option := range managerBeaconExpiryOptions {
			if values[option] <= 0 {
				return managerBeaconExpiry{}, fmt.Errorf("MGR beacon expiry bound lacks %s", option)
			}
		}
		e.Grace = max(e.Grace, values["mon_mgr_beacon_grace"])
		e.Tick = max(e.Tick, values["mon_tick_interval"])
		e.Propose = max(e.Propose, values["paxos_propose_interval"])
	}
	e.Bound = e.Grace + e.Tick + e.Propose
	return e, nil
}

// readManagerBeaconExpiry reads the expiry options from every owned MON's
// admin socket, which reports the running daemon's effective values.
func (c *fixtureCluster) readManagerBeaconExpiry(ctx context.Context) (managerBeaconExpiry, error) {
	monitors, err := c.cluster.Monitors(ctx)
	if err != nil {
		return managerBeaconExpiry{}, err
	}
	var values []map[string]float64
	for _, mon := range monitors {
		read := make(map[string]float64)
		for _, option := range managerBeaconExpiryOptions {
			call, cancel := context.WithTimeout(ctx, 15*time.Second)
			data, err := mon.AdminSocket(call, "config", "get", option)
			cancel()
			if err != nil {
				return managerBeaconExpiry{}, fmt.Errorf("mon.%s config get %s: %w", mon.DaemonName, option, err)
			}
			if read[option], err = parseConfigGetSeconds(data, option); err != nil {
				return managerBeaconExpiry{}, fmt.Errorf("mon.%s: %w", mon.DaemonName, err)
			}
		}
		values = append(values, read)
	}
	return newManagerBeaconExpiry(values)
}

// managerPauseObservation is the public receipt of one mgr-auth observation.
// The refusal is read before the map, so a map read that still lists the
// paused GID after the MONs refused it happened after that beacon client's
// last possible beacon.
type managerPauseObservation struct {
	Started       time.Time            `json:"started"`
	Finished      time.Time            `json:"finished"`
	Daemon        string               `json:"daemon"`
	PausedGID     uint64               `json:"paused_gid"`
	Epoch         uint64               `json:"epoch"`
	GID           uint64               `json:"gid"`
	Missing       bool                 `json:"missing"`
	ProcessStart  string               `json:"process_start"`
	Rejection     string               `json:"native_rejection"`
	Refused       []uint64             `json:"refused_global_ids"`
	State         string               `json:"state"`
	BeaconExpiry  *managerBeaconExpiry `json:"beacon_expiry,omitempty"`
	ManagerStatus ceph.ManagerStatus   `json:"status"`
}
