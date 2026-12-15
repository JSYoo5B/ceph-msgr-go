package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type namedMgrNativeMap struct {
	Epoch     uint32 `json:"epoch"`
	Name      string `json:"active_name"`
	GID       uint64 `json:"active_gid"`
	Available bool   `json:"available"`
}

type namedMgrNativeReceipt struct {
	Phase   string            `json:"phase"`
	Before  namedMgrNativeMap `json:"before"`
	After   namedMgrNativeMap `json:"after"`
	Version tellVersion       `json:"version"`
}

type namedMgrGoObservation struct {
	Action      string            `json:"action"`
	Target      string            `json:"target"`
	Result      ceph.Result       `json:"result"`
	Error       string            `json:"error,omitempty"`
	Unknown     bool              `json:"outcome_unknown"`
	ClientID    uint64            `json:"client_id"`
	FSID        string            `json:"fsid"`
	Manager     namedMgrNativeMap `json:"manager"`
	Endpoint    string            `json:"endpoint"`
	AuthExpires time.Time         `json:"auth_expires"`
	MgrExpires  time.Time         `json:"mgr_expires"`
	Closed      bool              `json:"closed"`
}

func namedMgrNativeObserve(t *testing.T, ctx context.Context, controlDir, phase string) namedMgrNativeReceipt {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "observe-named-mgr", "named-mgr-observed", phase); err != nil {
		t.Fatal("native named MGR observation", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "named-mgr-oracle-"+phase+".json"))
	var receipt namedMgrNativeReceipt
	if err != nil || len(data) > 1<<20 || json.Unmarshal(data, &receipt) != nil || receipt.Phase != phase || !receipt.Before.Available || !receipt.After.Available || receipt.Before.GID == 0 || receipt.Before.GID != receipt.After.GID || receipt.Before.Name != receipt.After.Name || receipt.Before.Epoch == 0 || receipt.After.Epoch < receipt.Before.Epoch || receipt.Version.Release != "tentacle" || !strings.HasPrefix(receipt.Version.Version, "20.2.") {
		t.Fatal("invalid independent native named MGR receipt", err, receipt)
	}
	return receipt
}

// MgrTellTo against the exact active manager name, checked against a fresh
// native `ceph tell mgr.<name>` bracketed by native MgrMap observations of one
// stable active identity. Covered natively: local refusal of absent, prefixed,
// wildcard and numeric names and of the standby; raw negative status and text
// (including an allow-all denial for a read-only identity) as CommandError;
// concurrent ordinary command, current tell and named tell on one session;
// ticket renewal with a stable GlobalID and binding; and, after one explicit
// mgr fail, local refusal of the old name and success with the new one.
// Across that failover a named Tell written to the failed manager and a
// current-target MgrTell written to it both end with an unknown outcome
// caused by the manager change (only the named one names a changed target),
// an unsent named Tell is refused with the changed target, and the
// current-target client's next MgrTell reaches the replacement without the
// written command being sent again.
// The race between a queued unstarted call and a binding change, and MON
// admission loss, are covered by synthetic peers only.
//
//spec:live MON/MGR commands
//scenario:covers CLIENT to MON/MGR
//fixture:isolated runs mgr fail on the named MGR; the active MGR is not restored
func TestCephNamedManagerTellIntegration(t *testing.T) {
	controlDir := ordinaryLogFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	prepareNativeManagerFailover(t, ctx, controlDir)
	before := namedMgrNativeObserve(t, ctx, controlDir, "before")
	c, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	var observations []namedMgrGoObservation
	record := func(action, target string, result ceph.Result, err error, s control.State) {
		item := namedMgrGoObservation{Action: action, Target: target, Result: result, ClientID: s.GlobalID, FSID: s.FSID.String(), Manager: namedMgrNativeMap{s.Manager.MapEpoch, s.Manager.Name, s.Manager.GlobalID, s.Manager.Available}, Endpoint: s.Manager.Endpoint, AuthExpires: s.AuthTicket.Expires, MgrExpires: s.MgrTicket.Expires, Closed: s.Closed}
		var unknown *messenger.OutcomeUnknownError
		item.Unknown = errors.As(err, &unknown)
		if err != nil {
			item.Error = err.Error()
		}
		observations = append(observations, item)
	}
	t.Cleanup(func() {
		data, err := json.MarshalIndent(observations, "", "  ")
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(controlDir, "named-mgr-results.json"), append(data, '\n'))
		}
		if err != nil {
			t.Error("preserve named MGR public results", err)
		}
	})
	state := waitClientState(t, c, ctx, func(s control.State) bool {
		return s.Manager.Available && s.Manager.MapEpoch >= before.After.Epoch && s.Manager.Name == before.After.Name && s.Manager.GlobalID == before.After.GID
	})
	name := state.Manager.Name
	record("initial-map", name, ceph.Result{}, nil, state)
	version := ceph.Command{JSON: []byte(`{"prefix":"version","format":"json"}`)}
	check := func(t *testing.T, name string, want tellVersion) {
		t.Helper()
		result, err := c.MgrTellTo(ctx, name, version)
		record("named-version", name, result, err, c.Snapshot())
		var got tellVersion
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &got) != nil || got != want {
			t.Fatal("named MGR/native version mismatch", result, err, got, want)
		}
		s := c.Snapshot()
		_, role, err := testcluster.SplitPeer(s.Manager.Endpoint)
		if err != nil || role != "mgr."+name || s.Manager.Name != name || !s.Manager.Ready || s.GlobalID == 0 || s.AuthRejection != nil {
			t.Fatal("named MGR target/identity", s, err)
		}
	}
	t.Run("exact_active_native", func(t *testing.T) { check(t, name, before.Version) })
	t.Run("nonactive_names_refused_locally", func(t *testing.T) {
		for _, n := range []string{"__missing_named_mgr__", "mgr." + name, "*", "0"} {
			result, err := c.MgrTellTo(ctx, n, version)
			record("nonactive-name-refusal", n, result, err, c.Snapshot())
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, control.ErrManagerNotFound) || errors.As(err, &unknown) {
				t.Fatal(n, err)
			}
		}
		for _, standby := range state.Manager.Standbys {
			result, err := c.MgrTellTo(ctx, standby.Name, version)
			record("standby-refusal", standby.Name, result, err, c.Snapshot())
			if !errors.Is(err, control.ErrManagerNotActive) {
				t.Fatal("standby substituted active", standby.Name, err)
			}
		}
	})
	t.Run("signed_unknown_command_and_readonly_denial", func(t *testing.T) {
		result, err := c.MgrTellTo(ctx, name, ceph.Command{JSON: []byte(`{"prefix":"__ceph_msgr_missing_tell__","format":"json"}`)})
		record("unknown-command", name, result, err, c.Snapshot())
		var server *ceph.CommandError
		if result.Code != -22 || !errors.As(err, &server) || server.Message != result.Message {
			t.Fatal(result, err)
		}
		options := integrationOptions(t)
		key, err := os.ReadFile(filepath.Join(controlDir, "readonly.key"))
		if err != nil {
			t.Fatal(err)
		}
		options.Key, err = ceph.ParseKey(strings.TrimSpace(string(key)))
		if err != nil {
			t.Fatal(err)
		}
		options.Identity = "client.readonly"
		readonly, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(readonly)
		result, err = readonly.MgrTellTo(ctx, name, version)
		record("readonly-command-denial", name, result, err, readonly.Snapshot())
		var auth *ceph.AuthenticationError
		var unknown *messenger.OutcomeUnknownError
		if result.Code != -13 || !errors.As(err, &server) || errors.As(err, &auth) || errors.As(err, &unknown) || server.Message != result.Message {
			t.Fatal(result, err)
		}
		if err := fixtureRecoveryRead(ctx, readonly, true); err != nil {
			t.Fatal("ordinary command after named denial", err)
		}
	})
	t.Run("mixed_shared_session_calls", func(t *testing.T) {
		var wg sync.WaitGroup
		type answer struct {
			result ceph.Result
			err    error
			tell   bool
		}
		answers := make(chan answer, 3)
		for i, call := range []func(context.Context, ceph.Command) (ceph.Result, error){c.MgrCommand, c.MgrTell, func(ctx context.Context, cmd ceph.Command) (ceph.Result, error) {
			return c.MgrTellTo(ctx, name, cmd)
		}} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				command := version
				if i == 0 {
					command = ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}
				}
				result, err := call(ctx, command)
				answers <- answer{result, err, i != 0}
			}()
		}
		wg.Wait()
		for range 3 {
			got := <-answers
			record("mixed-command-result", name, got.result, got.err, c.Snapshot())
			if got.err != nil || got.result.Code != 0 || !json.Valid(got.result.Data) {
				t.Fatal("mixed named/ordinary MGR result", got.result, got.err)
			}
			if got.tell {
				var v tellVersion
				if json.Unmarshal(got.result.Data, &v) != nil || v != before.Version {
					t.Fatal("mixed named tell/native result", v)
				}
			}
		}
	})
	t.Run("ticket_renewal_keeps_selected_daemon", func(t *testing.T) {
		baseline := c.Snapshot()
		record("before-ticket-renewal", name, ceph.Result{}, nil, baseline)
		renewed := waitClientState(t, c, ctx, func(s control.State) bool {
			return s.AuthTicket.Expires.After(baseline.AuthTicket.Expires) && s.MgrTicket.Expires.After(baseline.MgrTicket.Expires) && s.Monitor.Ready
		})
		record("after-ticket-renewal", name, ceph.Result{}, nil, renewed)
		if renewed.GlobalID != baseline.GlobalID || renewed.Manager.Name != name || renewed.Manager.GlobalID != baseline.Manager.GlobalID {
			t.Fatal("ticket renewal changed selected identity", baseline, renewed)
		}
		check(t, name, before.Version)
	})
	t.Run("failover_requires_explicit_new_name", func(t *testing.T) {
		// Two further clients name the active manager across the failover,
		// one on each side of the transmission boundary.
		//
		// unsent: its dial to the named manager is held by the test until
		// its own MgrMap no longer shows that manager, and then fails. The
		// command was never written.
		//
		// sent: its padded command was written to the named manager and
		// everything received on that connection afterwards is withheld.
		isManager := func(endpoint string) bool {
			_, role, _ := testcluster.SplitPeer(endpoint)
			return role == "mgr."+name
		}
		var dialMu sync.Mutex
		var managerDials []string // manager roles dialed by the two clients
		observed := func(dial func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
			return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				if _, role, _ := testcluster.SplitPeer(endpoint); strings.HasPrefix(role, "mgr.") {
					dialMu.Lock()
					managerDials = append(managerDials, role)
					dialMu.Unlock()
				}
				return dial(ctx, network, endpoint)
			}
		}
		errHeldDial := errors.New("named MGR dial held by the test across the failover")
		reached, release := make(chan struct{}), make(chan struct{})
		var reachedOnce sync.Once
		unsentOptions := integrationOptions(t)
		// The held dial must outlast the failover, not its setup bound.
		unsentOptions.ConnectTimeout = 2 * time.Minute
		plain := unsentOptions.DialContext
		unsentOptions.DialContext = observed(func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if !isManager(endpoint) {
				return plain(ctx, network, endpoint)
			}
			reachedOnce.Do(func() { close(reached) })
			select {
			case <-release:
				return nil, &net.OpError{Op: "dial", Net: network, Err: errHeldDial}
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		unsent, err := control.Dial(ctx, unsentOptions)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(unsent)
		hold := newCommandHold(4096, isManager)
		sentOptions := integrationOptions(t)
		sentOptions.DialContext = observed(hold.dialer(sentOptions.DialContext))
		sent, err := control.Dial(ctx, sentOptions)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(sent)
		// current: MgrTell takes its target from the client's own MgrMap.
		// Its padded command is written to the same manager and everything
		// received on that connection afterwards is withheld. Its hold
		// observes every manager connection, so a rewrite to the
		// replacement would be counted.
		currentHold := newCommandHold(4096, func(endpoint string) bool {
			_, role, _ := testcluster.SplitPeer(endpoint)
			return strings.HasPrefix(role, "mgr.")
		})
		currentOptions := integrationOptions(t)
		currentOptions.DialContext = currentHold.dialer(currentOptions.DialContext)
		current, err := control.Dial(ctx, currentOptions)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(current)
		if result, err := current.MgrTell(ctx, version); err != nil || result.Code != 0 || current.Snapshot().Manager.Name != name {
			t.Fatal("control current Tell of the current client", result.Code, err, current.Snapshot().Manager.Name)
		}
		if dials, large, _ := currentHold.counts(); dials != 1 || large != 0 {
			t.Fatal("a current-client write before the subject command reached the padded size", dials, large)
		}
		if result, err := sent.MgrTellTo(ctx, name, version); err != nil || result.Code != 0 {
			t.Fatal("control named Tell of the sent client", result.Code, err)
		}
		if dials, large, _ := hold.counts(); dials != 1 || large != 0 {
			t.Fatal("a write before the subject command reached the padded size", dials, large)
		}
		type outcome struct {
			result ceph.Result
			err    error
		}
		unsentDone, sentDone, currentDone := make(chan outcome, 1), make(chan outcome, 1), make(chan outcome, 1)
		go func() {
			result, err := unsent.MgrTellTo(ctx, name, version)
			unsentDone <- outcome{result, err}
		}()
		hold.armOnWrite()
		currentHold.armOnWrite()
		go func() {
			result, err := current.MgrTell(ctx, ceph.Command{JSON: append(append([]byte(nil), version.JSON...), strings.Repeat(" ", 40<<10)...)})
			currentDone <- outcome{result, err}
		}()
		go func() {
			result, err := sent.MgrTellTo(ctx, name, ceph.Command{JSON: append(append([]byte(nil), version.JSON...), strings.Repeat(" ", 40<<10)...)})
			sentDone <- outcome{result, err}
		}()
		for _, signal := range []struct {
			name string
			done <-chan struct{}
		}{{"the unsent client's dial to the named manager", reached}, {"the sent client's padded write", hold.bound},
			{"the return of that write", hold.wrote}, {"withheld received bytes after it", hold.received},
			{"the current client's padded write", currentHold.bound}, {"the return of the current write", currentHold.wrote},
			{"withheld received bytes after the current write", currentHold.received}} {
			select {
			case <-signal.done:
			case got := <-unsentDone:
				t.Fatal("the unsent named Tell ended before the failover", got.err)
			case got := <-sentDone:
				t.Fatal("the sent named Tell ended before the failover", got.err)
			case got := <-currentDone:
				t.Fatal("the sent current Tell ended before the failover", got.err)
			case <-ctx.Done():
				t.Fatal("never observed "+signal.name, ctx.Err())
			}
		}
		mutation, _ := json.Marshal(map[string]string{"prefix": "mgr fail", "who": name})
		if result, err := c.MonCommand(ctx, ceph.Command{JSON: mutation}); err != nil || result.Code != 0 {
			t.Fatal("once-only MGR fail", result, err)
		}
		// sent: the client fails the named manager's session when its MgrMap
		// changes. The written command keeps an unknown outcome and names the
		// changed target.
		select {
		case got := <-sentDone:
			record("sent-across-failover", name, got.result, got.err, sent.Snapshot())
			if !unknownOutcome(got.result, got.err) || !errors.Is(got.err, control.ErrManagerTargetChanged) || !errors.Is(got.err, control.ErrManagerChanged) {
				t.Fatal("a sent named Tell across the failover lost its unknown outcome or the changed-target cause", got.err)
			}
		case <-ctx.Done():
			t.Fatal("the failover did not end the sent named Tell", ctx.Err())
		}
		// current: the same unknown outcome caused by the manager change,
		// without a changed-target cause, since no target was named.
		select {
		case got := <-currentDone:
			record("current-sent-across-failover", name, got.result, got.err, current.Snapshot())
			if !unknownOutcome(got.result, got.err) || !errors.Is(got.err, control.ErrManagerChanged) || errors.Is(got.err, control.ErrManagerTargetChanged) {
				t.Fatal("a sent current Tell across the failover lost its unknown outcome or its manager-change cause", got.err)
			}
		case <-ctx.Done():
			t.Fatal("the failover did not end the sent current Tell", ctx.Err())
		}
		// unsent: only after its own map changed does its dial fail. The
		// call is then refused locally with the changed target; the dial
		// failure itself is not the result.
		waitClientState(t, unsent, ctx, func(s control.State) bool {
			return !s.Manager.Available || s.Manager.Name != name || s.Manager.GlobalID != before.After.GID
		})
		close(release)
		select {
		case got := <-unsentDone:
			record("unsent-across-failover", name, got.result, got.err, unsent.Snapshot())
			if !knownUnsent(got.result, got.err) || !errors.Is(got.err, control.ErrManagerTargetChanged) || !errors.Is(got.err, control.ErrManagerChanged) || errors.Is(got.err, errHeldDial) {
				t.Fatal("an unsent named Tell across the failover was not a known-unsent changed-target refusal", got.err)
			}
		case <-ctx.Done():
			t.Fatal("the failover did not end the unsent named Tell", ctx.Err())
		}
		// Neither call was moved to another manager or written again.
		dialMu.Lock()
		dialed := strings.Join(managerDials, ",")
		dialMu.Unlock()
		if _, large, _ := hold.counts(); dialed != "mgr."+name+",mgr."+name || large != 1 || hold.completeWrites() != 1 {
			t.Fatal("a named Tell across the failover dialed another manager, was written again or was not written in full", dialed, large, hold.completeWrites())
		}
		waitClientState(t, c, ctx, func(s control.State) bool {
			return s.Manager.Available && s.Manager.Name != name && s.Manager.GlobalID != before.After.GID
		})
		after := namedMgrNativeObserve(t, ctx, controlDir, "after")
		if after.After.Name == name || after.After.GID == before.After.GID {
			t.Fatal("native map did not change named MGR", after)
		}
		waitClientState(t, c, ctx, func(s control.State) bool {
			return s.Manager.MapEpoch >= after.After.Epoch && s.Manager.Name == after.After.Name && s.Manager.GlobalID == after.After.GID
		})
		_, err = c.MgrTellTo(ctx, name, version)
		record("old-name-after-failover", name, ceph.Result{}, err, c.Snapshot())
		var unknown *messenger.OutcomeUnknownError
		if (!errors.Is(err, control.ErrManagerNotFound) && !errors.Is(err, control.ErrManagerNotActive)) || errors.As(err, &unknown) {
			t.Fatal("old named target substituted replacement", err)
		}
		check(t, after.After.Name, after.Version)
		// The current client's next MgrTell is answered by the replacement,
		// and the written command was not sent again to any manager.
		waitClientState(t, current, ctx, func(s control.State) bool {
			return s.Manager.Available && s.Manager.Name == after.After.Name && s.Manager.GlobalID == after.After.GID
		})
		result, err := current.MgrTell(ctx, version)
		record("current-after-failover", after.After.Name, result, err, current.Snapshot())
		var replacement tellVersion
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &replacement) != nil || replacement != after.Version {
			t.Fatal("the current Tell after the failover disagrees with the native replacement", result.Code, err, replacement)
		}
		if _, role, err := testcluster.SplitPeer(current.Snapshot().Manager.Endpoint); err != nil || role != "mgr."+after.After.Name {
			t.Fatal("the current Tell after the failover did not run on the replacement", role, err)
		}
		if dials, large, _ := currentHold.counts(); dials != 2 || large != 1 || currentHold.completeWrites() != 1 {
			t.Fatal("the sent current Tell was written again or not in full", dials, large, currentHold.completeWrites())
		}
		if err := fixtureRecoveryRead(ctx, c, false); err != nil {
			t.Fatal(err)
		}
		if err := fixtureRecoveryRead(ctx, c, true); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("cancel_before_send_and_close", func(t *testing.T) {
		before, stop := context.WithCancel(ctx)
		stop()
		if _, err := c.MgrTellTo(before, name, version); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		record("client-closed", name, ceph.Result{}, nil, c.Snapshot())
		if _, err := c.MgrTellTo(ctx, name, version); !errors.Is(err, messenger.ErrClosed) {
			t.Fatal(err)
		}
	})
}
