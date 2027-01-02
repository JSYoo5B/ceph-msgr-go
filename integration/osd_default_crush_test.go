package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// defaultCrushFeatures is what an OSD of a default cluster requires beyond a
// client with v8 replies: CRUSH_TUNABLES (18), CRUSH_TUNABLES2 (25),
// CRUSH_TUNABLES3 (41) and CRUSH_V4 (48) of include/ceph_features.h.
const defaultCrushFeatures = uint64(1)<<18 | 1<<25 | 1<<41 | 1<<48

// addDefaultCrushOSD asks the fixture for one stock OSD on the default CRUSH
// map. It reports false if this run does not admit that.
func addDefaultCrushOSD(t *testing.T, ctx context.Context, controlDir string) bool {
	t.Helper()
	const label = "add"
	if err := testcluster.RequestControl(ctx, controlDir, "osd-default-crush", "osd-default-crush-completed", label); err != nil {
		t.Fatal("add the stock OSD", err)
	}
	var answer struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-default-crush.json"))
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Label != label {
		t.Fatal("default CRUSH fixture answer", err, string(data))
	}
	return answer.Admitted
}

// requireDefaultCrush reads the CRUSH map from the MON and fails unless it
// has the default tunables and only straw2 buckets.
func requireDefaultCrush(t *testing.T, ctx context.Context, admin *control.Client) {
	t.Helper()
	var crush struct {
		Buckets []struct {
			Name string `json:"name"`
			Alg  string `json:"alg"`
		} `json:"buckets"`
		Tunables map[string]any `json:"tunables"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush dump", "format": "json"}), &crush); err != nil || len(crush.Buckets) == 0 {
		t.Fatal("native CRUSH dump", err)
	}
	for _, bucket := range crush.Buckets {
		if bucket.Alg != "straw2" {
			t.Fatalf("bucket %s uses %s", bucket.Name, bucket.Alg)
		}
	}
	for name, want := range map[string]float64{"choose_local_tries": 0, "choose_local_fallback_tries": 0, "choose_total_tries": 50,
		"chooseleaf_descend_once": 1, "chooseleaf_vary_r": 1, "chooseleaf_stable": 1} {
		if crush.Tunables[name] != want {
			t.Fatalf("tunable %s is %v, not the default %v", name, crush.Tunables[name], want)
		}
	}
}

// TestCephOSDDefaultCrushIntegration opens OSD sessions on a cluster whose
// CRUSH map nobody changed: default tunables and straw2 buckets, read from the
// MON first. The test takes the target from the native OSDMap, as a caller
// with its own placement would.
//
//   - Without EnableOSDDefaultCrush the OSD refuses every profile with
//     ceph.ErrFeatures. For the v8 reply profiles it names exactly the four
//     bits that the option adds.
//   - With the option, both v8 reply profiles are identified, and the OSD
//     answers a command on the session.
//   - A changed primary affinity is admitted with the option. It shares
//     its feature bit with a default tunable, so the OSD cannot refuse it.
//   - An MSR rule makes the OSD refuse the same client for exactly CRUSH_MSR.
//     Reef has no MSR rules, so this step starts with Squid.
//
// Not verified: placement and object requests, which belong to the caller.
//
//spec:live Messenger/CephX
//ceph:cluster capabilities=osd-default-crush
//ceph:cluster key_type=aes connection_mode=crc capabilities=osd-default-crush
//scenario:covers CLIENT to OSD
//scenario:covers Messenger/CephX
func TestCephOSDDefaultCrushIntegration(t *testing.T) {
	base := integrationOptions(t)
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires a disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	if !addDefaultCrushOSD(t, ctx, controlDir) {
		t.Skip("requires the osd-default-crush fixture capability")
	}
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	requireDefaultCrush(t, ctx, admin)

	type osdDump struct {
		Epoch uint32 `json:"epoch"`
		OSDs  []struct {
			ID       int32   `json:"osd"`
			Affinity float64 `json:"primary_affinity"`
			Public   struct {
				Addrvec []struct {
					Type  string `json:"type"`
					Addr  string `json:"addr"`
					Nonce uint32 `json:"nonce"`
				} `json:"addrvec"`
			} `json:"public_addrs"`
		} `json:"osds"`
	}
	dump := func() osdDump {
		t.Helper()
		var d osdDump
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &d); err != nil || len(d.OSDs) != 1 || len(d.OSDs[0].Public.Addrvec) != 1 {
			t.Fatal("native OSDMap", err, len(d.OSDs))
		}
		return d
	}
	native := dump().OSDs[0]
	address := native.Public.Addrvec[0]
	target := osd.Target{ID: native.ID, Address: fmt.Sprintf("%s:%s/%d", address.Type, address.Addr, address.Nonce)}

	dial := func(profile control.OSDProfile, crush bool) *control.Client {
		t.Helper()
		options := integrationOptions(t)
		options.EnableOSD, options.OSDProfile, options.EnableOSDDefaultCrush = true, profile, crush
		c, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal("MON session", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	// newestMap opens a session, asks the OSD for its status and closes it.
	newestMap := func(c *control.Client) (uint32, error) {
		attempt, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		o, err := osd.Open(attempt, c, target)
		if err != nil {
			return 0, err
		}
		defer cleanuptest.Close(o)
		result, err := o.Command(attempt, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		if err != nil {
			return 0, err
		}
		var status struct {
			ID *int32 `json:"whoami"`
			// json.Number accepts the epoch with or without quotes.
			Newest json.Number `json:"newest_map"`
		}
		if err := json.Unmarshal(result.Data, &status); err != nil {
			return 0, fmt.Errorf("OSD status %q: %w", result.Data, err)
		}
		epoch, err := strconv.ParseUint(status.Newest.String(), 10, 32)
		if err != nil || epoch == 0 || status.ID == nil || *status.ID != target.ID {
			return 0, fmt.Errorf("OSD status %q names another OSD or no map", result.Data)
		}
		return uint32(epoch), nil
	}

	squid := testcluster.FixtureRelease(t).Number >= 19
	profiles := map[string]control.OSDProfile{"v8 request": control.OSDProfileReplicatedPGReplyV8}
	if squid {
		profiles["v9 request"] = control.OSDProfileReplicatedPGRequestV9ReplyV8
	}
	refused := func(name string, profile control.OSDProfile, want string) {
		t.Helper()
		_, err := newestMap(dial(profile, false))
		if !errors.Is(err, ceph.ErrFeatures) || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s without the opt-in: got %v, want a refusal with %q", name, err, want)
		}
	}
	refused("object hash", control.OSDProfileObjectHash, "peer requires")
	refused("v6 reply", control.OSDProfileReplicatedPG, "peer requires")
	for name, profile := range profiles {
		refused(name, profile, fmt.Sprintf("peer requires 0x%016x", defaultCrushFeatures))
		epoch, err := newestMap(dial(profile, true))
		if err != nil {
			t.Fatal(name, "with the opt-in", err)
		}
		t.Logf("%s: osd.%d refused the default client and identified the opt-in client at map %d", name, target.ID, epoch)
	}

	caller := dial(control.OSDProfileReplicatedPGReplyV8, true)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd primary-affinity", "id": target.ID, "weight": 0.5})
	changed := dump()
	if got := changed.OSDs[0].Affinity; got < 0.49 || got > 0.51 {
		t.Fatal("primary affinity unchanged", got)
	}
	for deadline := time.Now().Add(time.Minute); ; {
		epoch, err := newestMap(caller)
		if err != nil {
			t.Fatal("session with a changed primary affinity", err)
		}
		if epoch >= changed.Epoch {
			break
		}
		if !pollAgain(deadline, 500*time.Millisecond) {
			t.Fatal("the OSD did not receive the changed map", epoch, changed.Epoch)
		}
	}
	// Open another session after the OSD reports the new map. This
	// observes admission at that epoch, not the internal policy update.
	if epoch, err := newestMap(caller); err != nil || epoch < changed.Epoch {
		t.Fatal("admission after primary affinity map", epoch, err)
	}

	if !squid {
		return
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd set-require-min-compat-client", "version": "squid", "yes_i_really_mean_it": true})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd erasure-code-profile set", "name": "default-crush-msr",
		"profile": []string{"k=2", "m=2", "crush-failure-domain=osd", "crush-osds-per-failure-domain=2", "crush-num-failure-domains=2"}})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-erasure", "name": "default-crush-msr", "profile": "default-crush-msr"})
	admitted, err := refusedForCRUSHMSR(func() error { _, err := newestMap(caller); return err }, time.Minute, 500*time.Millisecond)
	if err != nil {
		t.Fatal("MSR rule with the opt-in", err)
	}
	t.Logf("the OSD refused the opt-in client for CRUSH_MSR after %d admitted attempts", admitted)
}
