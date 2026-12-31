package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephNativeManagerPreparationIntegration checks native manager readiness
// and standby state on the isolated preparation fixture before client traffic.
//
//ceph:suite native_mgr_preparation=1
//scenario:covers CLIENT to MON/MGR
//scenario:covers Daemon-to-daemon
func TestCephNativeManagerPreparationIntegration(t *testing.T) {
	if nativeProfile().NativeMGRPreparation != "1" {
		t.Skip("requires the isolated opt-in native MGR preparation acceptance fixture")
	}
	control := ordinaryLogFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	prepareNativeManagerFailover(t, ctx, control)
	c, clientCtx := fixtureClient(t, 4*time.Minute)
	initial := nativeManagerSnapshot(t, clientCtx, c, control, "initial").Manager
	if len(initial.Standbys) != 1 {
		t.Fatal("native preparation acceptance lacks a standby")
	}
	name := initial.Standbys[0].Name
	path := filepath.Join(control, "manager-preparation.jsonl")
	before, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if len(before) != 0 {
		t.Fatal("isolated preparation fixture already needed a restoration")
	}
	paused := initial.Standbys[0].GlobalID
	expiry := observeManagerPause(t, ctx, control, name, paused, true).BeaconExpiry
	if expiry == nil || expiry.Bound <= 0 {
		t.Fatal("native MON beacon expiry options not observed")
	}
	t.Logf("native MON beacon expiry bound %.1fs = mon_mgr_beacon_grace %.0fs + mon_tick_interval %.0fs + paxos_propose_interval %.1fs",
		expiry.Bound, expiry.Grace, expiry.Tick, expiry.Propose)
	timeline := &managerPauseTimeline{t: t}
	// The lease outlasts the 45 s hold; its cleanup resumes the standby
	// after a failure.
	lease := pauseDaemon(t, ctx, control, "mgr", name, leaseUntil(ctx))
	t.Logf("paused native standby mgr.%s (GID %d) for 45s with ordinary 12s AUTH/service tickets; Go clients remain unpaused", name, paused)
	resumeAt := time.Now().Add(45 * time.Second)
	for time.Now().Before(resumeAt) {
		timeline.add("paused", observeManagerPause(t, ctx, control, name, paused, false))
		holdFor(t, ctx, min(time.Second, time.Until(resumeAt)))
	}
	if _, err := resumeDaemon(ctx, lease); err != nil {
		t.Fatal("public standby resume", err)
	}
	t.Logf("resumed native standby mgr.%s", name)
	// On resume the beacon MonClient's overdue tick finds no keepalive ack
	// within mon_client_ping_timeout and reopens its session, presenting the
	// expired AUTH ticket to reclaim the paused GID; every MON refuses it. Its overdue beacon timer can fire
	// first and send one beacon on the old session, which re-registers the
	// paused GID (MgrMonitor::prepare_beacon); once the session is reopened
	// no further beacon leaves (pinned
	// ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc:788-800 and 1025-1069).
	// The 20 s window covers only the refusal and its MON attribution; a
	// re-registered stale slot is then held to the MON's own beacon expiry
	// bound, measured from the end of the first observation that lists it
	// after the MONs refused it. An observation reads committed maps, so the
	// GID can be listed missing while that beacon's re-registration is still
	// pending; the preparation then meets the slot registered again
	// (checkManagerRestoration).
	deadline := time.Now().Add(20 * time.Second)
	var stale time.Time
	var observed managerPauseObservation
	for {
		observed = observeManagerPause(t, ctx, control, name, paused, false)
		timeline.add("resumed", observed)
		switch observed.State {
		case "missing-refused":
		case "registered-stale":
			if stale.IsZero() {
				stale = observed.Finished
				deadline = stale.Add(time.Duration(expiry.Bound * float64(time.Second)))
				t.Logf("paused GID %d is registered after its MON refusal at epoch %d; MgrMonitor must drop it by %s",
					paused, observed.Epoch, deadline.Format(time.RFC3339Nano))
			}
		case "unrefused", "unattributed":
			if !stale.IsZero() {
				t.Fatalf("refusal evidence of mgr.%s disappeared after it was attributed: %+v", name, observed)
			}
		default:
			// A refusal of only another MonClient, or a new GID, leaves no
			// stale paused slot whose absence this test may expect.
			t.Fatalf("pause/resume did not refuse the paused beacon client; no restoration branch claimed: %+v", observed)
		}
		if observed.State == "missing-refused" {
			break
		}
		if observed.Started.After(deadline) {
			t.Fatalf("pause/resume did not establish exact missing native AUTH refusal within its bound; no restoration branch claimed: %+v", observed)
		}
		holdFor(t, ctx, 250*time.Millisecond)
	}
	if !isMonClientAuthRefusal(observed.Rejection) {
		t.Fatal("native refusal is not the exact MonClient AUTH refusal", observed.Rejection)
	}
	t.Logf("independent native refusal of paused GID %d observed with mgr.%s missing at epoch %d before preparation", paused, name, observed.Epoch)
	prepareNativeManagerFailover(t, ctx, control)
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal("missing once-only native restoration receipt", err)
	}
	branch, err := checkManagerRestoration(after, name, paused, observed)
	if err != nil {
		t.Fatalf("restoration did not record one missing-daemon restoration with the exact native refusal: %v: %s", err, after)
	}
	t.Logf("native restoration branch: %s", branch)
	final := nativeManagerSnapshot(t, clientCtx, c, control, "restored").Manager
	if final.Name != initial.Name || final.GlobalID != initial.GlobalID || len(final.Standbys) != 1 || final.Standbys[0].Name != name || final.Standbys[0].GlobalID == initial.Standbys[0].GlobalID || c.Snapshot().Manager.Ready {
		t.Fatal("once-only public restart did not restore two owned slots while preserving active identity and lazy Go MGR state", final)
	}
	// A second healthy preparation must remain read-only and append no receipt.
	prepareNativeManagerFailover(t, ctx, control)
	unchanged, err := os.ReadFile(path)
	if err != nil || string(unchanged) != string(after) {
		t.Fatal("healthy preparation repeated a native daemon restart", err)
	}
	t.Log("native missing standby AUTH refusal triggered one public Stop/Start, preserved its receipt, restored both owned slots, and healthy preparation performed no further restart")
}

// monClientMethods is the refusal of a MonClient of Quincy or Reef, which names the
// methods of both sides instead of the error
// (ceph/ceph/blob/v18.2.7/src/mon/MonClient.cc, 1828-1850).
var monClientMethods = regexp.MustCompile(` handle_auth_bad_method server allowed_methods \[([0-9,]*)\] but i only support \[([0-9,]*)\]$`)

// isMonClientAuthRefusal reports whether a MGR's log line says that a MON
// refused its credentials. Both releases log the same line when the two sides have no
// method in common, and that is no such refusal.
func isMonClientAuthRefusal(line string) bool {
	if strings.Contains(line, "handle_auth_bad_method failed to auth with my available methods: (13) Permission denied") {
		return true
	}
	methods := monClientMethods.FindStringSubmatch(line)
	if methods == nil {
		return false
	}
	supported := strings.Split(methods[2], ",")
	return slices.ContainsFunc(strings.Split(methods[1], ","), func(allowed string) bool {
		return allowed != "" && slices.Contains(supported, allowed)
	})
}

// checkManagerRestoration checks the receipts a preparation appended after
// the test observed the paused GID missing with its refusal. The observation
// reads the committed MgrMap, and the MON leader may already hold a
// re-registration it has not committed: the beacon the resumed daemon sends
// on its old session before the refused reclaim adds the paused GID to the
// pending map as a new standby
// (ceph/ceph/blob/v20.2.4/src/mon/MgrMonitor.cc:603-613), and the proposal
// is delayed up to paxos_propose_interval after the last commit
// (ceph/ceph/blob/v20.2.4/src/mon/PaxosService.cc:188-202). Periodic
// 49143548227 logged "Standby manager daemon b started" at 18:33:39.322, the
// refused reclaim at 18:33:39.323, an observation of epoch 5 without mgr.b
// at 18:33:39.4-39.8 and mgr.b in epoch 6 at 18:33:40.26. So the preparation
// meets one of two native states:
//
//   - the daemon is still missing: one receipt, the missing-daemon
//     restoration;
//   - a later epoch lists the paused GID again: the registered-slot receipt
//     with that GID and an epoch past the observed one, then, once
//     MgrMonitor drops the slot at beacon expiry, the missing-daemon
//     restoration at a later epoch still.
//
// Both carry the observed refusal of the paused GID. Any other sequence (a
// new GID, a restoration before the slot is dropped, a second restoration)
// fails.
func checkManagerRestoration(receipts []byte, name string, paused uint64, observed managerPauseObservation) (string, error) {
	type receipt struct {
		Daemon     string   `json:"daemon"`
		Rejection  string   `json:"native_rejection"`
		Refused    []uint64 `json:"refused_global_ids"`
		Registered bool     `json:"registered"`
		GID        uint64   `json:"gid"`
		Action     string   `json:"action"`
		Epoch      uint32   `json:"epoch"`
	}
	lines := strings.Split(strings.TrimSpace(string(receipts)), "\n")
	if len(lines) > 2 {
		return "", fmt.Errorf("%d receipts", len(lines))
	}
	parsed := make([]receipt, len(lines))
	for i, line := range lines {
		if err := json.Unmarshal([]byte(line), &parsed[i]); err != nil {
			return "", fmt.Errorf("receipt %d: %w", i, err)
		}
		r := parsed[i]
		if r.Daemon != "mgr."+name || r.Rejection != observed.Rejection || !slices.Contains(r.Refused, paused) {
			return "", fmt.Errorf("receipt %d is not the observed refusal of mgr.%s GID %d", i, name, paused)
		}
	}
	restored := parsed[len(parsed)-1]
	if restored.Registered || restored.GID != 0 || restored.Action != managerRestoreMissing || restored.Epoch < observed.Epoch {
		return "", errors.New("the last receipt is not a missing-daemon restoration")
	}
	if len(parsed) == 1 {
		return managerBranchMissing, nil
	}
	again := parsed[0]
	if !again.Registered || again.GID != paused || again.Action != managerRegisteredRefusal || again.Epoch <= observed.Epoch || restored.Epoch <= again.Epoch {
		return "", fmt.Errorf("the first of two receipts is not the paused GID registered after epoch %d", observed.Epoch)
	}
	return managerBranchReregistered, nil
}

// The fixture's receipt actions
// and the two restoration branches checkManagerRestoration accepts.
const (
	managerRestoreMissing     = "restore missing native daemon before independent failover"
	managerRegisteredRefusal  = "observe native refusal in registered slot before independent failover"
	managerBranchMissing      = "missing at preparation"
	managerBranchReregistered = "re-registered after the observation, restored after beacon expiry"
)

// managerPauseObservation is the fixture's mgr-auth receipt.
type managerPauseObservation struct {
	Started      time.Time `json:"started"`
	Finished     time.Time `json:"finished"`
	Daemon       string    `json:"daemon"`
	Epoch        uint32    `json:"epoch"`
	GID          uint64    `json:"gid"`
	Missing      bool      `json:"missing"`
	ProcessStart string    `json:"process_start"`
	Rejection    string    `json:"native_rejection"`
	Refused      []uint64  `json:"refused_global_ids"`
	State        string    `json:"state"`
	BeaconExpiry *struct {
		Grace   float64 `json:"mon_mgr_beacon_grace"`
		Tick    float64 `json:"mon_tick_interval"`
		Propose float64 `json:"paxos_propose_interval"`
		Bound   float64 `json:"bound_seconds"`
	} `json:"beacon_expiry"`
}

func observeManagerPause(t *testing.T, ctx context.Context, control, name string, paused uint64, expiry bool) managerPauseObservation {
	t.Helper()
	args := []string{name, strconv.FormatUint(paused, 10)}
	if expiry {
		args = append(args, "expiry")
	}
	if err := testcluster.RequestControl(ctx, control, "verify-mgr-auth", "mgr-auth-verify", args...); err != nil {
		t.Fatal("observe native MGR pause", err)
	}
	var observed managerPauseObservation
	data, err := os.ReadFile(filepath.Join(control, "manager-native-auth.json"))
	if err != nil || json.Unmarshal(data, &observed) != nil {
		t.Fatal("native MGR pause observation", err)
	}
	if observed.Daemon != "mgr."+name {
		t.Fatal("native refusal belongs to a different daemon", observed.Daemon)
	}
	return observed
}

// holdFor blocks for d unless ctx ends first.
func holdFor(t *testing.T, ctx context.Context, d time.Duration) {
	t.Helper()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(d):
	}
}

// managerPauseTimeline logs each change of the observed native state.
type managerPauseTimeline struct {
	t    *testing.T
	last string
}

func (l *managerPauseTimeline) add(phase string, o managerPauseObservation) {
	key := fmt.Sprint(phase, o.State, o.Epoch, o.GID, o.ProcessStart, o.Rejection, o.Refused)
	if key == l.last {
		return
	}
	l.last = key
	l.t.Logf("%s %s..%s: epoch %d gid %d state %s refused %v process %q rejection %q", phase,
		o.Started.Format("15:04:05.000"), o.Finished.Format("15:04:05.000"), o.Epoch, o.GID, o.State, o.Refused, o.ProcessStart, o.Rejection)
}
