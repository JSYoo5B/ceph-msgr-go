package main

import (
	"bufio"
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
)

// managerAuthRejectionText is the explicit native MonClient refusal that a
// ceph-mgr logs once the MON no longer retains its AUTH secret (pinned
// MonClient.cc:1968-1998 and CephxServiceHandler.cc:253-260). Only one of the
// latest ceph-mgr process counts: an old refusal from an earlier respawn
// cannot authorize another restart. No Go subject's authentication is
// retried here.
const managerAuthRejectionText = "monclient(hunting): handle_auth_bad_method failed to auth with my available methods: (13) Permission denied"

// managerRefusalLogBytes bounds each log window of one
// diagnostics.CollectManagerRefusals read: the MGR's latest process and each
// MON since that process started.
const managerRefusalLogBytes = 32 << 20

// monitorRefusalLogBytes bounds the whole container log of one MON that
// completeMonitorRefusals scans.
const monitorRefusalLogBytes = 256 << 20

// nativeManagerRefusal reads one owned MGR's latest-process MonClient -13
// line and the global IDs whose reclaim the owned MONs refused for its
// entity since that process started, through
// diagnostics.CollectManagerRefusals. With scanAlways the MON evidence is
// required even without a -13 line.
func (c *fixtureCluster) nativeManagerRefusal(ctx context.Context, manager *ceph.ManagerContainer, scanAlways bool) (managerRefusal, error) {
	observed, err := ctdiagnostics.CollectManagerRefusals(ctx, c.cluster, manager, ctdiagnostics.LogConfig{MaxBytes: managerRefusalLogBytes})
	if err != nil {
		return managerRefusal{}, err
	}
	if observed.Status == ctdiagnostics.LogComplete && (scanAlways || len(observed.Refusals) != 0) {
		err = completeMonitorRefusals(observed, func(name string, scan func(io.Reader) error) error {
			mon, err := c.daemon(ctx, "mon", name)
			if err != nil {
				return err
			}
			return scanContainerLog(ctx, mon.Logs, monitorRefusalLogBytes, scan)
		})
		if err != nil {
			return managerRefusal{}, err
		}
	}
	return interpretManagerRefusals(observed, scanAlways)
}

// completeMonitorRefusals replaces each truncated MON window with a scan of
// that MON's whole container log. A MON logs every command it receives in one
// line, so a test that sends an oversized command leaves a line that
// CollectManagerRefusals cuts, or a window beyond its bound. read passes the
// complete log of a MON to scan, or fails.
func completeMonitorRefusals(observed *ctdiagnostics.ManagerRefusals, read func(name string, scan func(io.Reader) error) error) error {
	for i := range observed.Monitors {
		mon := &observed.Monitors[i]
		if mon.Status != ctdiagnostics.LogTruncated {
			continue
		}
		stamp, _, _ := strings.Cut(observed.Start.Text, " ")
		since, err := time.Parse(cephLogStamp, stamp)
		if err != nil {
			return fmt.Errorf("native mgr.%s process start has no log time: %w", observed.Name, err)
		}
		var refusals []ctdiagnostics.MonitorRefusal
		err = read(mon.Name, func(r io.Reader) error {
			refusals, err = scanMonitorReclaims(r, "mgr."+observed.Name, since)
			return err
		})
		if err != nil {
			return fmt.Errorf("mon.%s complete log for native mgr.%s refusal attribution: %w", mon.Name, observed.Name, err)
		}
		mon.Refusals, mon.Status = refusals, ctdiagnostics.LogComplete
	}
	return nil
}

// cephLogStamp is the time layout that starts a Ceph daemon's log lines.
const cephLogStamp = "2006-01-02T15:04:05.999999999-0700"

// monitorReclaimLine matches the start of a MON line that refused a global_id
// reclaim (CephxServiceHandler.cc:111-143).
var monitorReclaimLine = regexp.MustCompile(`^(\S+) [0-9a-f]+ +-?\d+ cephx server (\S+):\s+attempt to reclaim global_id (\d+) (without presenting ticket|using bad ticket|using mismatching ticket)`)

// scanMonitorReclaims returns the reclaims of entity that a MON log refused
// at or after since. It reads r to its end and judges each line by its start,
// which holds the whole refusal; the rest of a longer line is read and
// dropped.
func scanMonitorReclaims(r io.Reader, entity string, since time.Time) ([]ctdiagnostics.MonitorRefusal, error) {
	var refusals []ctdiagnostics.MonitorRefusal
	lines := bufio.NewReaderSize(r, 64<<10)
	for {
		line, rest, err := lines.ReadLine()
		if errors.Is(err, io.EOF) {
			return refusals, nil
		}
		if err != nil {
			return nil, err
		}
		if m := monitorReclaimLine.FindSubmatch(line); m != nil && string(m[2]) == entity {
			at, err := time.Parse(cephLogStamp, string(m[1]))
			if err != nil {
				return nil, err
			}
			id, err := strconv.ParseUint(string(m[3]), 10, 64)
			if err != nil {
				return nil, err
			}
			if !at.Before(since) {
				refusals = append(refusals, ctdiagnostics.MonitorRefusal{Reason: string(m[4]), GlobalID: id})
			}
		}
		for rest {
			if _, rest, err = lines.ReadLine(); err != nil && !errors.Is(err, io.EOF) {
				return nil, err
			}
		}
	}
}

// interpretManagerRefusals keeps the latest exact MonClient -13 line of the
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
		if strings.Contains(line.Text, managerAuthRejectionText) {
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
