package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

const configFixtureOption = "client_mount_timeout"
const configFixtureRaw = "ceph_msgr_config_fixture_raw"

// Stop a real command at its first context check while it owns the slot.
// An extra pre-admission check cannot open the gate early.
type slotContext struct {
	context.Context
	calls   chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (g *slotContext) Err() error {
	if soleSlotHeld(g.calls) {
		g.once.Do(func() { close(g.entered) })
		<-g.Done()
	}
	return g.Context.Err()
}

func holdCommandSlot(t *testing.T, ctx context.Context, c *control.Client) func() {
	t.Helper()
	held, cancel := context.WithCancel(ctx)
	gate := &slotContext{Context: held, calls: client.Of(c).Calls, entered: make(chan struct{})}
	if len(gate.calls) != 0 || cap(gate.calls) != 1 {
		cancel()
		t.Fatal("expected one free command slot")
	}
	finished := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(gate, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		finished <- err
	}()
	release := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-finished:
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, context.Canceled) || errors.As(err, &unknown) {
				t.Errorf("unsent command cancellation: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("command did not release the slot")
		}
	})
	t.Cleanup(release)
	select {
	case <-gate.entered:
		if !soleSlotHeld(gate.calls) {
			t.Fatal("command lost the slot")
		}
	case err := <-finished:
		finished <- err
		t.Fatal("command returned before occupying the slot", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return release
}

func soleSlotHeld(calls chan struct{}) bool { return cap(calls) == 1 && len(calls) == 1 }

func countManagerDials(o *control.Options, counter *atomic.Uint32) {
	dial := o.DialContext
	o.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(address)
		if strings.HasPrefix(role, "mgr.") {
			counter.Add(1)
		}
		return dial(ctx, network, address)
	}
}

func configFixtureSubset(config map[string]string) map[string]string {
	selected := make(map[string]string)
	for _, key := range []string{configFixtureOption, configFixtureRaw} {
		if value, ok := config[key]; ok {
			selected[key] = value
		}
	}
	return selected
}

func waitEffectiveConfig(t *testing.T, ctx context.Context, stream *control.ConfigStream, want map[string]string) map[string]string {
	t.Helper()
	for {
		config, err := stream.Next(ctx)
		if err != nil {
			t.Fatal("receive expected effective config", err)
		}
		if reflect.DeepEqual(configFixtureSubset(config), want) {
			return config
		}
	}
}

func drainConfigUpdates(t *testing.T, ctx context.Context, stream *control.ConfigStream) {
	t.Helper()
	quiet, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	for {
		if _, err := stream.Next(quiet); errors.Is(err, context.DeadlineExceeded) {
			return
		} else if err != nil {
			t.Fatal("drain redundant registration snapshots", err)
		}
	}
}

func verifyNativeConfig(t *testing.T, ctx context.Context, control, identity, label string, got map[string]string) {
	t.Helper()
	probe, stop := context.WithTimeout(ctx, 15*time.Second)
	err := testcluster.ControlDaemon(probe, control, "verify", "config", identity+" "+label)
	stop()
	if err != nil {
		t.Fatal("fresh bounded native CLI config oracle", label, err)
	}
	data, err := os.ReadFile(filepath.Join(control, "config-oracle.json"))
	var oracle struct {
		RequestID  uint64            `json:"request_id"`
		Identity   string            `json:"identity"`
		Label      string            `json:"label"`
		Values     map[string]string `json:"values"`
		MapSHA256  string            `json:"map_sha256"`
		MapEntries int               `json:"map_entries"`
	}
	if err != nil || len(data) > 32<<10 || json.Unmarshal(data, &oracle) != nil || oracle.RequestID == 0 || oracle.Identity != identity || oracle.Label != label || oracle.MapEntries != len(got) || oracle.MapSHA256 != configMapFingerprint(got) || !reflect.DeepEqual(oracle.Values, configFixtureSubset(got)) {
		t.Fatal("full effective config differs from fresh native CLI", identity, label, err)
	}
}

func configMapFingerprint(config map[string]string) string {
	keys := make([]string, 0, len(config))
	for key := range config {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	hash := sha256.New()
	var length [8]byte
	for _, key := range keys {
		for _, raw := range []string{key, config[key]} {
			binary.BigEndian.PutUint64(length[:], uint64(len(raw)))
			hash.Write(length[:])
			hash.Write([]byte(raw))
		}
	}
	return hex.EncodeToString(hash.Sum(nil))
}

type configFixtureSetting struct {
	who, key, value string
	present         bool
}

func captureConfigFixtureSettings(t *testing.T, ctx context.Context, admin *control.Client) []configFixtureSetting {
	t.Helper()
	result, err := admin.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"config dump","format":"json"}`)})
	var entries []struct{ Section, Name, Value, Mask string }
	if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &entries) != nil {
		t.Fatal("capture original controlled config settings", result.Code, err)
	}
	saved := []configFixtureSetting{{who: "global", key: configFixtureOption}, {who: "client", key: configFixtureOption}, {who: "client.test", key: configFixtureOption}, {who: "client.test", key: configFixtureRaw}}
	for _, entry := range entries {
		for i := range saved {
			if entry.Section == saved[i].who && entry.Name == saved[i].key && entry.Mask == "" {
				if saved[i].present {
					t.Fatal("duplicate original controlled config setting")
				}
				saved[i].value, saved[i].present = entry.Value, true
			}
		}
	}
	return saved
}

func restoreConfigFixtureSettings(t *testing.T, saved []configFixtureSetting) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Error("authenticate fresh controlled-config cleanup", err)
		return
	}
	defer cleanuptest.Close(admin)
	for _, entry := range saved {
		command := map[string]any{"prefix": "config rm", "who": entry.who, "name": entry.key}
		if entry.present {
			command["prefix"], command["value"], command["force"] = "config set", entry.value, true
		}
		encoded, _ := json.Marshal(command)
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
		if err != nil || result.Code != 0 {
			t.Errorf("restore controlled %s/%s once: code=%d error=%v", entry.who, entry.key, result.Code, err)
		}
	}
}

func configMutationOnce(t *testing.T, ctx context.Context, admin *control.Client, command map[string]any) {
	t.Helper()
	encoded, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	// Mutations are submitted once, including cleanup. An uncertain result
	// fails the test; no command is re-executed in a fresh session.
	result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
	if err != nil || result.Code != 0 {
		t.Fatal("once-only controlled config mutation", result.Code, err)
	}
}
