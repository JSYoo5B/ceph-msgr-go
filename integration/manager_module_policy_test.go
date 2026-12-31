package integration_test

import (
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"net"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephManagerModulePolicyIntegration checks the configured module policy
// against the running managers for the modules available in this image.
//
//scenario:covers CLIENT to MON/MGR
func TestCephManagerModulePolicyIntegration(t *testing.T) {
	testcluster.NeedsCeph(t, 19) // Quincy and Reef 18.2.7 have no "mgr module force disable"
	controlDir := ordinaryLogFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := integrationOptions(t)
	dial := options.DialContext
	var managerDials atomic.Uint32
	options.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(address)
		if role == "mgr.a" || role == "mgr.b" {
			managerDials.Add(1)
		}
		return dial(ctx, network, address)
	}
	client, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	initial := nativeManagerSnapshot(t, ctx, client, controlDir, "initial")
	// The MON lists one policy for each release from Octopus (15) to its own
	// (MgrMonitor.cc, always_on_modules).
	release := uint32(testcluster.FixtureRelease(t).Number)
	if len(initial.Manager.AlwaysOnModules) != int(release)-14 || len(initial.Manager.ForceDisabledModules) != 0 {
		t.Fatal("unexpected disposable fixture policy", initial.Manager)
	}
	for _, module := range []string{"progress", "status"} {
		if !slices.Contains(initial.Manager.AlwaysOnModules[release], module) || slices.Contains(initial.Manager.EnabledModules, module) {
			t.Fatal("fixture module is not solely always-on", module)
		}
	}
	command := func(prefix string, args map[string]any) {
		t.Helper()
		cmd, err := newCommand(prefix, args)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.MonCommand(ctx, cmd); err != nil {
			t.Fatal(prefix, err)
		}
	}
	remaining := make(map[string]bool)
	t.Cleanup(func() {
		if len(remaining) == 0 {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		admin, err := control.Dial(cleanup, integrationOptions(t))
		if err != nil {
			t.Error("restore always-on fixture modules", err)
			return
		}
		defer cleanuptest.Close(admin)
		for module := range remaining {
			cmd, _ := newCommand("mgr module enable", map[string]any{"module": module})
			if _, err := admin.MonCommand(cleanup, cmd); err != nil {
				t.Error("restore always-on fixture module", module, err)
			}
		}
	})
	// Mutate only this disposable cluster, once per command. Two disabled
	// modules also exercise the native dump's repeated "module" object keys.
	for _, module := range []string{"progress", "status"} {
		command("mgr module force disable", map[string]any{"module": module, "yes_i_really_mean_it": true})
		remaining[module] = true
		waitClientState(t, client, ctx, func(state control.State) bool {
			return slices.Contains(state.Manager.ForceDisabledModules, module)
		})
	}
	disabled := nativeManagerSnapshot(t, ctx, client, controlDir, "disabled")
	if !reflect.DeepEqual(disabled.Manager.ForceDisabledModules, []string{"progress", "status"}) || !reflect.DeepEqual(disabled.Manager.AlwaysOnModules, initial.Manager.AlwaysOnModules) {
		t.Fatal("force-disable changed base policy or lost a module", disabled.Manager)
	}
	disabled.Manager.AlwaysOnModules[release][0] = "caller-owned"
	disabled.Manager.ForceDisabledModules[0] = "caller-owned"
	if slices.Contains(client.Snapshot().Manager.AlwaysOnModules[release], "caller-owned") || slices.Contains(client.Snapshot().Manager.ForceDisabledModules, "caller-owned") {
		t.Fatal("policy snapshot aliases client map")
	}
	active := client.Snapshot().Manager.Name
	command("mgr fail", map[string]any{"who": active})
	waitClientState(t, client, ctx, func(state control.State) bool { return state.Manager.Available && state.Manager.Name != active })
	replacement := nativeManagerSnapshot(t, ctx, client, controlDir, "replacement")
	if !reflect.DeepEqual(replacement.Manager.ForceDisabledModules, []string{"progress", "status"}) {
		t.Fatal("active transition lost force-disabled policy", replacement.Manager)
	}
	for _, module := range []string{"progress", "status"} {
		delete(remaining, module)
		command("mgr module enable", map[string]any{"module": module})
		waitClientState(t, client, ctx, func(state control.State) bool { return !slices.Contains(state.Manager.ForceDisabledModules, module) })
	}
	restored := nativeManagerSnapshot(t, ctx, client, controlDir, "restored")
	if !reflect.DeepEqual(restored.Manager.AlwaysOnModules, initial.Manager.AlwaysOnModules) || len(restored.Manager.ForceDisabledModules) != 0 || restored.Manager.Ready || managerDials.Load() != 0 {
		t.Fatal("restored policy or lazy MGR connection differs", restored.Manager, managerDials.Load())
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	closed := client.Snapshot()
	if !closed.Closed || !reflect.DeepEqual(closed.Manager.AlwaysOnModules, restored.Manager.AlwaysOnModules) || !reflect.DeepEqual(closed.Manager.ForceDisabledModules, restored.Manager.ForceDisabledModules) {
		t.Fatal("Close lost last reported module policy", closed.Manager)
	}
}
