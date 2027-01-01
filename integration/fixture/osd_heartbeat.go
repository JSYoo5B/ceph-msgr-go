package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

// The osd-heartbeat control replays the fixture provider's cluster-network
// heartbeat recipe (ceph-testcontainers-go v1.0.1,
// TestOSDHeartbeatFailure and docs/guides/fault-injection.md)
// through the provider's public API on
// this fixture's three OSDs, which its capability gives a separate cluster
// network (ceph.NetworkConfig.WithSeparateClusterNetwork; the provider
// refuses it with IPv4-mapped IPv6 addresses, and with IPv6 both bridges
// carry the IPv6 subnets).
//
// Pinned ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc check_failure: the MON
// marks an OSD down once failure reports from at least
// mon_osd_min_down_reporters distinct subtrees of the
// mon_osd_reporter_subtree_level type (an OSD counts by itself when its CRUSH
// location has no such bucket, as in this fixture's flat CRUSH map) have
// lasted the heartbeat grace, and logs that decision to the cluster log. The
// pinned src/osd/OSD.cc handle_osd_map/_committed_osd_maps then has the
// marked OSD report itself dead and rebind its cluster messenger, which
// fails without the cluster endpoint, so the OSD shuts itself down. A
// restored endpoint does not restart it; Start does.
//
// Requests are "<id> <action> <osd>":
//
//	cut <osd>      read the grace and reporter settings and the OSD map,
//	               disconnect the OSD's cluster endpoint and wait for a map
//	               that marks it down
//	exit <osd>     wait until the OSD's container has stopped on its own and
//	               keep its exit code, its rebind lines and the cluster log
//	               lines that name it
//	restore <osd>  restore the endpoint, start the container and wait for a
//	               map that has the OSD up
//
// Each request replaces osd-heartbeat-receipt.json. The control records what
// it saw and judges nothing; the test parses and judges the records. A cut
// that was not restored, or an OSD that was not started, is restored and
// started when the fixture terminates.
var capOSDHeartbeat = defineCapability("osd-heartbeat",
	"give the three OSDs a separate cluster network and let one test cut one OSD's cluster endpoint, then restore the endpoint and start the OSD",
	"OSD=1 OSD_STORE=bluestore OSD_REPLICAS=3 MAPPED_IPV6=0", nil)

const (
	osdHeartbeatReceiptFile = "osd-heartbeat-receipt.json"
	// osdHeartbeatDownBound bounds the wait for the map that marks the cut
	// OSD down: the 20 s grace, a few report intervals and the MON's tick.
	osdHeartbeatDownBound = 3 * time.Minute
	// osdHeartbeatExitBound bounds the wait for the marked OSD to stop.
	osdHeartbeatExitBound = 2 * time.Minute
	// osdHeartbeatUpBound bounds the wait for the started OSD to be up.
	osdHeartbeatUpBound = 3 * time.Minute
	// osdHeartbeatLogLines is how many cluster log entries are read back.
	osdHeartbeatLogLines = 300
	// osdHeartbeatMaxLine bounds every retained log line.
	osdHeartbeatMaxLine = 1024
)

// osdHeartbeatMapState is one OSD of a native `osd dump`.
type osdHeartbeatMapState struct {
	OSD    int    `json:"osd"`
	UUID   string `json:"uuid"`
	Up     int    `json:"up"`
	In     int    `json:"in"`
	UpFrom int    `json:"up_from"`
	DownAt int    `json:"down_at"`
}

// osdHeartbeatMap is the epoch and OSDs of one native `osd dump`.
type osdHeartbeatMap struct {
	Epoch int                    `json:"epoch"`
	OSDs  []osdHeartbeatMapState `json:"osds"`
}

func (m osdHeartbeatMap) osd(id int) (osdHeartbeatMapState, bool) {
	for _, o := range m.OSDs {
		if o.OSD == id {
			return o, true
		}
	}
	return osdHeartbeatMapState{}, false
}

// osdHeartbeatFixtureReceipt is the public receipt of the control: native
// settings, maps, container state and log lines, no key material.
type osdHeartbeatFixtureReceipt struct {
	Phase          string           `json:"phase"`
	Target         int              `json:"target"`
	ClusterNetwork bool             `json:"separate_cluster_network"`
	Grace          string           `json:"osd_heartbeat_grace"`
	MinReporters   string           `json:"mon_osd_min_down_reporters"`
	SubtreeLevel   string           `json:"mon_osd_reporter_subtree_level"`
	Before         *osdHeartbeatMap `json:"before,omitempty"`
	CutStartedAt   time.Time        `json:"cut_started_at"`
	CutAt          time.Time        `json:"cut_at"`
	Down           *osdHeartbeatMap `json:"down,omitempty"`
	DownSeenAt     time.Time        `json:"down_seen_at"`
	MarkedAfter    float64          `json:"marked_after_s"`
	Exited         bool             `json:"exited"`
	ExitSeenAt     time.Time        `json:"exit_seen_at"`
	ExitCode       int              `json:"exit_code"`
	RebindLines    []string         `json:"rebind_lines"`
	ClusterLog     []string         `json:"cluster_log"`
	Restored       bool             `json:"restored"`
	Started        bool             `json:"started"`
	After          *osdHeartbeatMap `json:"after,omitempty"`
}

// osdHeartbeatScope is the one cut the fixture owns.
type osdHeartbeatScope struct {
	target  *ceph.OSDContainer
	cut     *fault.NetworkInterruption
	receipt osdHeartbeatFixtureReceipt
}

func (c *fixtureCluster) osdHeartbeatMap(ctx context.Context) (osdHeartbeatMap, error) {
	data, err := c.cephCommand(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return osdHeartbeatMap{}, fmt.Errorf("native osd dump: %w", err)
	}
	var dump osdHeartbeatMap
	if err := json.Unmarshal(data, &dump); err != nil || dump.Epoch <= 0 || len(dump.OSDs) == 0 {
		return osdHeartbeatMap{}, fmt.Errorf("native osd dump has no epoch or OSDs: %v", err)
	}
	return dump, nil
}

// osdHeartbeatWaitMap reads the OSD map once a second until ok accepts it.
func (c *fixtureCluster) osdHeartbeatWaitMap(ctx context.Context, bound time.Duration, what string, ok func(osdHeartbeatMap) bool) (osdHeartbeatMap, error) {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	for {
		dump, err := c.osdHeartbeatMap(ctx)
		if err == nil && ok(dump) {
			return dump, nil
		}
		select {
		case <-ctx.Done():
			return dump, fmt.Errorf("%s was not observed within %s: %v", what, bound, errors.Join(err, ctx.Err()))
		case <-time.After(time.Second):
		}
	}
}

func boundedLine(line string) string {
	line = strings.TrimSpace(line)
	if len(line) > osdHeartbeatMaxLine {
		return line[:osdHeartbeatMaxLine]
	}
	return line
}

// osdHeartbeatRequest answers one request of the control.
func (c *fixtureCluster) osdHeartbeatRequest(ctx context.Context, out string, fields []string) error {
	if len(fields) != 3 || !c.profile.admits(capOSDHeartbeat) {
		return errors.New("invalid OSD heartbeat request, or the profile does not admit osd-heartbeat")
	}
	id, err := strconv.Atoi(fields[2])
	if err != nil || id < 0 {
		return errors.New("invalid OSD heartbeat target")
	}
	switch fields[1] {
	case "cut":
		err = c.cutOSDHeartbeat(ctx, id)
	case "exit":
		err = c.observeOSDHeartbeatExit(ctx, id)
	case "restore":
		err = c.restoreOSDHeartbeat(ctx, id)
	default:
		return errors.New("invalid OSD heartbeat action")
	}
	if err != nil {
		return fmt.Errorf("OSD heartbeat %s osd.%d: %w", fields[1], id, err)
	}
	s := c.osdHeartbeat
	s.receipt.Phase = fields[1]
	data, err := json.Marshal(s.receipt)
	if err != nil {
		return err
	}
	return publishAckData(out, osdHeartbeatReceiptFile, data)
}

func (c *fixtureCluster) cutOSDHeartbeat(ctx context.Context, id int) error {
	s := c.osdHeartbeat
	if s != nil {
		return errors.New("the OSD heartbeat control already cut an endpoint")
	}
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return err
	}
	s = &osdHeartbeatScope{receipt: osdHeartbeatFixtureReceipt{Target: id, ClusterNetwork: true}}
	for _, osd := range osds {
		if osd.ID == id {
			s.target = osd
		}
	}
	if s.target == nil {
		return fmt.Errorf("osd.%d is not owned by the fixture", id)
	}
	for _, setting := range []struct {
		who, name string
		value     *string
	}{
		{"osd", "osd_heartbeat_grace", &s.receipt.Grace},
		{"mon", "mon_osd_min_down_reporters", &s.receipt.MinReporters},
		{"mon", "mon_osd_reporter_subtree_level", &s.receipt.SubtreeLevel},
	} {
		value, err := c.cephCommand(ctx, "config", "get", setting.who, setting.name)
		if err != nil {
			return fmt.Errorf("native config get %s %s: %w", setting.who, setting.name, err)
		}
		*setting.value = strings.TrimSpace(string(value))
	}
	before, err := c.osdHeartbeatMap(ctx)
	if err != nil {
		return err
	}
	s.receipt.Before = &before
	// The clock of this process bounds the records the test attributes
	// to this cut: nothing logged before the cut started or after the
	// map with the OSD down (or its container's exit) was read belongs to
	// it.
	s.receipt.CutStartedAt = time.Now().UTC()
	cutCtx, cancel := context.WithTimeout(ctx, time.Minute)
	cut, err := fault.InterruptNetwork(cutCtx, c.cluster, s.target, ceph.ClusterNetworkPlane)
	cancel()
	if cut != nil {
		// A handle returned with an error may still have disconnected
		// the endpoint; Terminate restores it.
		s.cut = cut
		c.osdHeartbeat = s
	}
	if err != nil {
		return fmt.Errorf("interrupt the cluster endpoint of osd.%d: %w", id, err)
	}
	s.receipt.CutAt = time.Now().UTC()
	down, err := c.osdHeartbeatWaitMap(ctx, osdHeartbeatDownBound, fmt.Sprintf("a map with osd.%d down", id), func(m osdHeartbeatMap) bool {
		state, ok := m.osd(id)
		return ok && state.Up == 0
	})
	if err != nil {
		return err
	}
	s.receipt.DownSeenAt = time.Now().UTC()
	s.receipt.Down, s.receipt.MarkedAfter = &down, s.receipt.DownSeenAt.Sub(s.receipt.CutAt).Round(time.Second).Seconds()
	return nil
}

func (c *fixtureCluster) observeOSDHeartbeatExit(ctx context.Context, id int) error {
	s := c.osdHeartbeat
	if s == nil || s.target.ID != id || s.receipt.Phase != "cut" {
		return errors.New("an exit request needs the cut of the same OSD first")
	}
	wait, cancel := context.WithTimeout(ctx, osdHeartbeatExitBound)

	err := pollUntil(wait, time.Second, "wait for container exit", func(last *pollEvidence) (bool, error) {
		state, err := s.target.State(wait)
		if err != nil {
			last.record(nil, err)
			return false, nil
		}
		last.record(state.Status, nil)
		if state.Running {
			return false, nil
		}
		s.receipt.Exited, s.receipt.ExitCode, s.receipt.ExitSeenAt = true, state.ExitCode, time.Now().UTC()

		return true, nil
	})
	cancel()
	if err != nil {
		return err
	}
	return c.collectOSDHeartbeatLogs(ctx, id)
}

func (c *fixtureCluster) collectOSDHeartbeatLogs(ctx context.Context, id int) error {
	s := c.osdHeartbeat
	err := scanContainerLog(ctx, s.target.Logs, 64<<20, func(reader io.Reader) error {
		scanner := bufio.NewScanner(reader)
		scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
		for scanner.Scan() {
			if line := scanner.Text(); strings.Contains(line, "rebind cluster_messenger failed") && len(s.receipt.RebindLines) < 16 {
				s.receipt.RebindLines = append(s.receipt.RebindLines, boundedLine(line))
			}
		}
		return scanner.Err()
	})
	if err != nil {
		return fmt.Errorf("read the logs of osd.%d: %w", id, err)
	}
	log, err := c.cephCommand(ctx, "log", "last", strconv.Itoa(osdHeartbeatLogLines), "info", "cluster")
	if err != nil {
		return fmt.Errorf("native log last: %w", err)
	}
	name := fmt.Sprintf("osd.%d ", id)
	for _, line := range strings.Split(string(log), "\n") {
		if strings.Contains(line, name) {
			s.receipt.ClusterLog = append(s.receipt.ClusterLog, boundedLine(line))
		}
	}
	return nil
}

func (c *fixtureCluster) restoreOSDHeartbeat(ctx context.Context, id int) error {
	s := c.osdHeartbeat
	if s == nil || s.target.ID != id || s.receipt.Phase != "exit" {
		return errors.New("a restore request needs the exit of the same OSD first")
	}
	if err := boundedControl(ctx, s.cut.Restore); err != nil {
		return fmt.Errorf("restore the cluster endpoint of osd.%d: %w", id, err)
	}
	s.receipt.Restored = true
	if err := boundedControl(ctx, s.target.Start); err != nil {
		return fmt.Errorf("start osd.%d: %w", id, err)
	}
	s.receipt.Started = true
	after, err := c.osdHeartbeatWaitMap(ctx, osdHeartbeatUpBound, fmt.Sprintf("a map with osd.%d up", id), func(m osdHeartbeatMap) bool {
		state, ok := m.osd(id)
		return ok && state.Up == 1
	})
	if err != nil {
		return err
	}
	s.receipt.After = &after
	return nil
}

// finishOSDHeartbeat restores a cut the test left in place and starts an
// OSD it left stopped. It is called before the cluster terminates.
func (c *fixtureCluster) finishOSDHeartbeat(ctx context.Context) error {
	s := c.osdHeartbeat
	if s == nil {
		return nil
	}
	var errs []error
	if !s.receipt.Restored {
		if err := boundedControl(ctx, s.cut.Restore); err != nil {
			errs = append(errs, fmt.Errorf("restore the cluster endpoint of osd.%d: %w", s.receipt.Target, err))
		} else {
			s.receipt.Restored = true
		}
	}
	if s.receipt.Restored {
		if state, err := s.target.State(ctx); err != nil {
			errs = append(errs, err)
		} else if !state.Running {
			errs = append(errs, boundedControl(ctx, s.target.Start))
		}
	}
	return errors.Join(errs...)
}

var _ = defineRequestControl("osd-heartbeat", controlAfterRanked, (*fixtureCluster).osdHeartbeatRequest)

var _ = collectDiagnosticFiles(osdHeartbeatReceiptFile)
