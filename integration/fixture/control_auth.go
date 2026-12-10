package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	return interpretManagerRefusals(observed, scanAlways)
}

// interpretManagerRefusals keeps the latest exact MonClient -13 line of the
// MGR's latest process and unions the global IDs of the MONs' refused
// reclaims (CephxServiceHandler.cc:111-143 names the refused global_id; an
// "unexpected key" refusal names none). A window that is not complete is an
// error, never "nothing refused": the MGR's when it has a -13 line or
// scanAlways asks for MON attribution, and every MON's then.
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
		if len(fields) != 3 && (len(fields) != 4 || fields[3] != "expiry") || c.profile.nativeMgrPreparation != "1" {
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
		if len(fields) != 2 || !shortTicketGateLabels[fields[1]] || c.profile.shortTickets != "1" {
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

// saveMetadata (diagnostics.go) collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"manager-native-auth.json",
)
