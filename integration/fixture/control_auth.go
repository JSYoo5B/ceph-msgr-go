package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	ctdiagnostics "github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// managerAuthRejectionText is the explicit native MonClient refusal that a
// ceph-mgr logs once the MON no longer retains its AUTH secret (pinned
// MonClient.cc:1968-1998 and CephxServiceHandler.cc:253-260). Only one of the
// latest ceph-mgr process counts: an old refusal from an earlier respawn
// cannot authorize another restart. No Go subject's authentication is
// retried here.
const managerAuthRejectionText = "monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"

// managerMethodsLine is the only line that a ceph-mgr of Quincy or Reef logs when a MON
// ends its authentication (ceph/ceph/blob/v18.2.7/src/mon/MonClient.cc, 1828-1850).
// It does not name the error, and it is the same when the two sides have no
// method in common.
var managerMethodsLine = regexp.MustCompile(`^\S+ [0-9a-f]+ +-?\d+ monclient\(hunting\): handle_auth_bad_method server allowed_methods \[([0-9,]*)\] but i only support \[([0-9,]*)\]$`)

// isManagerAuthRejection reports whether a line of a ceph-mgr is the refusal of
// its credentials. The line of Quincy and Reef is one only when the server allows a method
// that the MGR supports: the method was then not what the MON refused.
func isManagerAuthRejection(line string) bool {
	if strings.Contains(line, managerAuthRejectionText) {
		return true
	}
	methods := managerMethodsLine.FindStringSubmatch(line)
	if methods == nil {
		return false
	}
	supported := strings.Split(methods[2], ",")
	return slices.ContainsFunc(strings.Split(methods[1], ","), func(allowed string) bool {
		return allowed != "" && slices.Contains(supported, allowed)
	})
}

// managerRefusalLogBytes bounds each log window of one
// diagnostics.CollectManagerRefusals read: the MGR's latest process and each
// MON since that process started.
const managerRefusalLogBytes = 32 << 20

// monitorRefusalLogBytes bounds the Docker log stream of one MON that
// completeMonitorRefusals reads since the MGR's process start.
const monitorRefusalLogBytes = 256 << 20

// nativeManagerRefusal reads one owned MGR's latest-process MonClient -13
// line and the global IDs whose reclaim the owned MONs refused for its
// entity since that process started, through
// diagnostics.CollectManagerRefusals. With scanAlways the MON evidence is
// required even without a -13 line.
func (c *fixtureCluster) nativeManagerRefusal(ctx context.Context, manager *ceph.ManagerContainer, scanAlways bool) (managerRefusal, error) {
	config := ctdiagnostics.LogConfig{MaxBytes: managerRefusalLogBytes}
	var process *ctdiagnostics.ProcessLog
	if c.profile.roleRelease(mgrCeph).Number < 19 {
		// CollectManagerRefusals keeps only lines that name the error. Reading
		// the MGR first leaves the MON logs to cover every refusal it logged.
		var err error
		if process, err = ctdiagnostics.CollectProcessLog(ctx, c.cluster, manager.Container, config); err != nil {
			return managerRefusal{}, err
		}
	}
	observed, err := ctdiagnostics.CollectManagerRefusals(ctx, c.cluster, manager, config)
	if err != nil {
		return managerRefusal{}, err
	}
	addMethodRefusals(observed, process)
	if observed.Status == ctdiagnostics.LogComplete && (scanAlways || len(observed.Refusals) != 0) {
		docker, err := testcontainers.NewDockerClientWithOpts(ctx)
		if err != nil {
			return managerRefusal{}, err
		}
		defer func() { _ = docker.Close() }()
		err = completeMonitorRefusals(ctx, observed, func(ctx context.Context, id string, since time.Time) (io.ReadCloser, error) {
			return docker.ContainerLogs(ctx, id, client.ContainerLogsOptions{ShowStdout: true, ShowStderr: true, Timestamps: true,
				Since: since.UTC().Format(time.RFC3339Nano)})
		})
		if err != nil {
			return managerRefusal{}, err
		}
	}
	return interpretManagerRefusals(observed, scanAlways)
}

// addMethodRefusals adds the refusals that Quincy and Reef log without an error to
// those of the same MGR process. process is nil on later releases. A process
// that has been replaced since is not the latest one, so its lines do not count.
func addMethodRefusals(observed *ctdiagnostics.ManagerRefusals, process *ctdiagnostics.ProcessLog) {
	if process == nil || !process.Start.Time.Equal(observed.Start.Time) || process.Start.Text != observed.Start.Text {
		return
	}
	if observed.Status == ctdiagnostics.LogComplete {
		observed.Status = process.Status
	}
	for _, line := range process.Lines {
		if managerMethodsLine.MatchString(line.Text) && isManagerAuthRejection(line.Text) {
			observed.Refusals = append(observed.Refusals, line)
		}
	}
}

// completeMonitorRefusals reads each truncated MON window again, to its end.
// A MON logs every command it receives in one line, so a test that sends an
// oversized command leaves a line that CollectManagerRefusals cuts, or a
// window beyond its bound. The window stays the provider's: the entries that
// Docker recorded at or after LogSource.Since. The time that a daemon prints
// in a line is coarser and precedes its delivery, so it cannot replace the
// Docker time. open returns the multiplexed log of a container since a time,
// with Docker timestamps.
func completeMonitorRefusals(ctx context.Context, observed *ctdiagnostics.ManagerRefusals, open func(ctx context.Context, id string, since time.Time) (io.ReadCloser, error)) error {
	for i := range observed.Monitors {
		mon := &observed.Monitors[i]
		if mon.Status != ctdiagnostics.LogTruncated {
			continue
		}
		if mon.Since.IsZero() || !mon.Since.Equal(observed.Start.Time) {
			return fmt.Errorf("mon.%s log window does not begin at the native mgr.%s process start", mon.Name, observed.Name)
		}
		var refusals []ctdiagnostics.MonitorRefusal
		err := scanContainerLog(ctx, func(ctx context.Context) (io.ReadCloser, error) {
			return open(ctx, mon.ContainerID, mon.Since)
		}, monitorRefusalLogBytes, func(r io.Reader) (err error) {
			refusals, err = scanMonitorReclaims(r, "mgr."+observed.Name, mon.Since)
			return err
		})
		if err != nil {
			return fmt.Errorf("mon.%s complete log for native mgr.%s refusal attribution: %w", mon.Name, observed.Name, err)
		}
		mon.Refusals, mon.Status = refusals, ctdiagnostics.LogComplete
	}
	return nil
}

// monitorReclaimLine matches a MON line that refused a global_id reclaim
// (CephxServiceHandler.cc:111-143).
var monitorReclaimLine = regexp.MustCompile(`^\S+ [0-9a-f]+ +-?\d+ cephx server (\S+):\s+attempt to reclaim global_id (\d+) (without presenting ticket|using bad ticket|using mismatching ticket)\r*$`)

// scanMonitorReclaims returns the reclaims of entity that a MON refused in
// the entries that Docker recorded at or after since. r is a multiplexed
// Docker log with timestamps. It fails unless it reads r to its end and
// every line has a Docker time.
func scanMonitorReclaims(r io.Reader, entity string, since time.Time) ([]ctdiagnostics.MonitorRefusal, error) {
	var refusals []ctdiagnostics.MonitorRefusal
	err := scanDockerLogLines(r, func(line []byte, cut bool) error {
		stamp, text, _ := bytes.Cut(line, []byte(" "))
		at, err := time.Parse(time.RFC3339Nano, string(stamp))
		if err != nil {
			return errors.New("a log line has no Docker time")
		}
		// A refusal is short, so a cut line is none.
		m := monitorReclaimLine.FindSubmatch(text)
		if cut || at.Before(since) || m == nil || string(m[1]) != entity {
			return nil
		}
		id, err := strconv.ParseUint(string(m[2]), 10, 64)
		if err != nil {
			return err
		}
		refusals = append(refusals, ctdiagnostics.MonitorRefusal{Reason: string(m[3]), GlobalID: id})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return refusals, nil
}

// interpretManagerRefusals keeps the latest exact MonClient refusal line of the
// MGR's latest process and unions the global IDs of the MONs' refused
// reclaims (CephxServiceHandler.cc:111-143 names the refused global_id; an
// "unexpected key" refusal names none). Changed or truncated MGR logs always
// fail. Without a -13 line or scanAlways, a missing start marker is allowed.
// Otherwise attribution requires complete MGR and MON windows.
func interpretManagerRefusals(observed *ctdiagnostics.ManagerRefusals, scanAlways bool) (managerRefusal, error) {
	if observed == nil {
		return managerRefusal{}, errors.New("no native MGR refusal observation")
	}
	daemon := "mgr." + observed.Name
	refusal := managerRefusal{Start: observed.Start.Text}
	for _, line := range observed.Refusals {
		if isManagerAuthRejection(line.Text) {
			refusal.Line = line.Text
		}
	}
	if refusal.Line == "" && !scanAlways && observed.Status != ctdiagnostics.LogChanged && observed.Status != ctdiagnostics.LogTruncated {
		return managerRefusal{Start: refusal.Start}, nil
	}
	if observed.Status != ctdiagnostics.LogComplete {
		return managerRefusal{}, fmt.Errorf("native %s latest-process log is %s", daemon, observed.Status)
	}
	if len(observed.Monitors) == 0 {
		return managerRefusal{}, fmt.Errorf("no owned MON logs for native %s refusal attribution", daemon)
	}
	for _, mon := range observed.Monitors {
		if mon.Status != ctdiagnostics.LogComplete {
			return managerRefusal{}, fmt.Errorf("mon.%s log for native %s refusal attribution is %s", mon.Name, daemon, mon.Status)
		}
		for _, refused := range mon.Refusals {
			if refused.GlobalID != 0 {
				refusal.Refused = append(refusal.Refused, refused.GlobalID)
			}
		}
	}
	slices.Sort(refusal.Refused)
	refusal.Refused = slices.Compact(refusal.Refused)
	return refusal, nil
}

// controlManagerAuthRequest answers "<id> <name> <paused GID> [expiry]" for
// the native MGR preparation acceptance with one managerPauseObservation of
// mgr.<name>; "expiry" also reads the owned MONs' managerBeaconExpiry.
func (c *fixtureCluster) controlManagerAuthRequest(ctx context.Context, out string) error {
	var fields []string
	var err error
	fields, err = c.request(out, "verify-mgr-auth")
	if err != nil {
		return err
	}
	if fields != nil {
		if len(fields) != 3 && (len(fields) != 4 || fields[3] != "expiry") || !c.profile.nativeMgrPreparation {
			return errors.New("native MGR rejection observation is restricted to its opt-in acceptance fixture")
		}
		paused, err := strconv.ParseUint(fields[2], 10, 64)
		if err != nil || paused == 0 {
			return errors.New("native MGR rejection observation needs the paused standby GID")
		}
		daemons, owned, err := c.ownedManagers(ctx)
		if err != nil {
			return err
		}
		daemon, names := daemons[fields[1]], make(map[string]bool)
		for _, name := range owned {
			names[name] = true
		}
		if daemon == nil {
			return fmt.Errorf("native MGR rejection observation of unowned mgr.%s", fields[1])
		}
		observation := managerPauseObservation{Started: time.Now().UTC(), Daemon: "mgr." + fields[1], PausedGID: paused}
		if len(fields) == 4 {
			expiry, err := c.readManagerBeaconExpiry(ctx)
			if err != nil {
				return err
			}
			observation.BeaconExpiry = &expiry
		}
		// The refusal is read before the map (managerPauseObservation).
		refusal, err := c.nativeManagerRefusal(ctx, daemon, false)
		if err != nil {
			return err
		}
		state, err := c.observeManagerMap(ctx)
		if err != nil {
			return err
		}
		identities, err := managerPreparationIdentities(state, names)
		if err != nil {
			return err
		}
		observation.Finished = time.Now().UTC()
		observation.Epoch, observation.GID, observation.Missing = state.Epoch, identities[fields[1]], identities[fields[1]] == 0
		observation.ProcessStart, observation.Rejection, observation.Refused = refusal.Start, refusal.Line, refusal.Refused
		observation.State = classifyManagerPause(paused, observation.GID, refusal)
		observation.ManagerStatus = state
		data, err := json.Marshal(observation)
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(out, "manager-native-auth.json"), data, 0644); err != nil {
			return err
		}
		if err = publishAck(out, "mgr-auth-verify."+fields[0]); err != nil {
			return err
		}
	}
	return nil
}

var _ = defineControl("mgr-auth", frozenControlRank(23), (*fixtureCluster).controlManagerAuthRequest)

func (c *fixtureCluster) controlManagerKeyringRequest(ctx context.Context, out string) error {
	var fields []string
	var err error
	fields, err = c.request(out, "verify-mgr-keyring")
	if err != nil {
		return err
	}
	if fields != nil {
		if len(fields) != 2 || !shortTicketGateLabels[fields[1]] || !c.profile.shortTickets {
			return errors.New("native MGR keyring gate is restricted to the short-ticket fixture")
		}
		if err = c.verifyShortTicketGate(ctx, out, fields[1]); err != nil {
			return err
		}
		if err = publishAck(out, "mgr-keyring-verify."+fields[0]); err != nil {
			return err
		}
	}
	return nil
}

var _ = defineControl("mgr-keyring", frozenControlRank(24), (*fixtureCluster).controlManagerKeyringRequest)

func (c *fixtureCluster) controlAuthBundleRequest(ctx context.Context, out string) error {
	var fields []string
	var err error
	fields, err = c.request(out, "collect-auth-bundle")
	if err != nil {
		return err
	}
	if fields != nil {
		if len(fields) != 2 {
			return errors.New("invalid auth first-failure bundle request")
		}
		if err = c.collectAuthBundleControl(ctx, out, fields[0], fields[1]); err != nil {
			return err
		}
		if err = publishAck(out, "auth-bundle-collect."+fields[0]); err != nil {
			return err
		}
	}
	return nil
}

var _ = defineControl("auth-bundle", frozenControlRank(25), (*fixtureCluster).controlAuthBundleRequest)

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"manager-native-auth.json",
)
