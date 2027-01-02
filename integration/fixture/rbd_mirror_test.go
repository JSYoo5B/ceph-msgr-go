package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/moby/moby/api/types/container"
)

// rbdMirrorSelector is the native test that declares rbd-mirror
// (its //ceph: lines).
const rbdMirrorSelector = "^TestCephRBDMirrorPathRecoveryIntegration$"

func TestRBDMirrorMarkerOnlyReachesExclusiveTestEnvironment(t *testing.T) {
	// A caller-supplied marker cannot enable a broad suite or another row.
	t.Setenv(rbdMirrorMarker, "1")
	base := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "1", rbdMirrorMarker: "1"}
	for _, runtime := range []string{"host", "container"} {
		for _, selector := range []string{rbdMirrorSelector, "", "^TestCeph.*Integration$", "^TestCeph(OSD|MonOSDMaps).*Integration$", "^TestCephRBDMirrorPathRecoveryIntegration", copyFromLateErrorSelector} {
			t.Run(runtime+"/"+selector, func(t *testing.T) {
				p, err := loadProfile(func(key string) string {
					switch key {
					case "CEPH_MSGR_TEST_RUNTIME":
						return runtime
					case "CEPH_MSGR_TEST_RUN":
						return selector
					case "CEPH_MSGR_TEST_CAPABILITIES":
						return declaredCapabilities(t, selector)
					}
					return base[key]
				})
				if err != nil {
					t.Fatal(err)
				}
				want := ""
				if selector == rbdMirrorSelector {
					want = "1"
				}
				inputs := p.testEnvironment("/out", "")
				if inputs[rbdMirrorMarker] != want || p.rbdMirrorSelected() != (want == "1") {
					t.Fatal("RBD mirror marker did not match exclusive selection", selector)
				}
				env := envList(inputs)
				if runtime == "host" {
					env = environment(inputs, true)
				}
				count := 0
				for _, field := range env {
					if strings.HasPrefix(field, rbdMirrorMarker+"=") {
						count++
						if field != rbdMirrorMarker+"="+want {
							t.Fatal("inherited marker enabled an unrelated suite", field)
						}
					}
				}
				if count != 1 {
					t.Fatal("test marker was absent or duplicated", count)
				}
				if _, leaked := p.containerEnvironment()[rbdMirrorMarker]; leaked {
					t.Fatal("RBD mirror marker leaked to daemon environment")
				}
			})
		}
	}
}

func TestRBDMirrorSelectionRequiresItsFixtureShape(t *testing.T) {
	selected := profile{osd: true, osdStore: "bluestore", osdReplicas: "1", osdProfile: "legacy-v6", ipFamily: "4", mappedIPv6: false, rbdBase: false, mdsFresh: false, osdCachePools: false, mgrService: false, testRun: rbdMirrorSelector, capabilities: "rbd-mirror"}
	if !selected.rbdMirrorSelected() {
		t.Fatal("the closed single-BlueStore IPv4 profile is not selected")
	}
	for name, change := range map[string]func(*profile){
		"memstore":   func(p *profile) { p.osdStore = "memstore" },
		"three OSDs": func(p *profile) { p.osdReplicas = "3" },
		"pg v8":      func(p *profile) { p.osdProfile = "replicated-pg-v8" },
		"IPv6":       func(p *profile) { p.ipFamily = "6" },
		"RBD base":   func(p *profile) { p.rbdBase = true },
		"MDS":        func(p *profile) { p.mdsFresh = true },
		"soak":       func(p *profile) { p.osdSoak = "1m" },
		"selector":   func(p *profile) { p.testRun = "^TestCeph.*Integration$" },
		"no OSD":     func(p *profile) { p.osd = false },
	} {
		p := selected
		change(&p)
		if p.rbdMirrorSelected() {
			t.Fatal("RBD mirror selected for", name)
		}
	}
	if selected.cleanupBudget() < 3*60e9 {
		t.Fatal("RBD mirror cleanup budget is shorter than its owned teardown")
	}
}

func TestRBDMirrorControlRequiresExclusiveSelector(t *testing.T) {
	for _, p := range []profile{{}, {osd: true, osdStore: "bluestore", osdReplicas: "1", osdProfile: "legacy-v6", ipFamily: "4", testRun: ".*"}} {
		out := t.TempDir()
		if err := writeRequestFile(out, "rbd-mirror", "1 start\n"); err != nil {
			t.Fatal(err)
		}
		c := &fixtureCluster{profile: p}
		if err := c.controlRBDMirrorRequest(context.Background(), out); err == nil {
			t.Fatal("nonexclusive RBD mirror checkpoint admitted")
		}
		if c.rbdMirror != nil {
			t.Fatal("refused request created an owned scope")
		}
	}
}

func TestRBDMirrorControlEnforcesPhaseOrder(t *testing.T) {
	p := profile{osd: true, osdStore: "bluestore", osdReplicas: "1", osdProfile: "legacy-v6", ipFamily: "4", mappedIPv6: false, rbdBase: false, mdsFresh: false, osdCachePools: false, mgrService: false, testRun: rbdMirrorSelector, capabilities: "rbd-mirror"}
	for _, tc := range []struct {
		scope  *rbdMirrorScope
		action string
	}{
		{nil, "cut"},
		{nil, "restore"},
		{nil, "finish"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "start"}}, "start"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "start"}}, "restore"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "start", Error: "cut: failed"}}, "cut"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "restore"}, finished: true}, "finish"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "start"}}, "replay"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "cut"}}, "group-snapshot"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "group-snapshot"}}, "group-snapshot"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "restore"}}, "journal-group-snapshot"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "journal-group-snapshot"}}, "journal-group-snapshot"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "group-snapshot", Error: "group-snapshot: failed"}}, "journal-group-snapshot"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "group-snapshot"}}, "journal-cut"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "journal-group-snapshot"}}, "journal-restore"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "journal-cut", Error: "journal-cut: failed"}}, "journal-restore"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "journal-cut"}}, "migration-prepare"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "journal-restore"}}, "migration-execute"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "migration-prepare"}}, "migration-commit"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "migration-commit"}}, "migration-commit"},
		{&rbdMirrorScope{receipt: rbdMirrorFixtureReceipt{Phase: "migration-commit"}}, "journal-cut"},
	} {
		out := t.TempDir()
		if err := writeRequestFile(out, "rbd-mirror", "7 "+tc.action+"\n"); err != nil {
			t.Fatal(err)
		}
		c := &fixtureCluster{profile: p, rbdMirror: tc.scope}
		if err := c.controlRBDMirrorRequest(context.Background(), out); err == nil {
			t.Fatalf("action %s admitted after %+v", tc.action, tc.scope)
		}
		if _, err := os.Stat(filepath.Join(out, "rbd-mirror-done.7")); err == nil {
			t.Fatal("refused action was acknowledged")
		}
	}
}

func TestRBDMirrorSessionProjection(t *testing.T) {
	raw := []byte(`{"name":"client","messenger":{"my_addrs":{"addrvec":[]},"connections":[
{"async_connection":{"state":"STATE_CONNECTION_ESTABLISHED","status":{"connected":true},"peer":{"type":"client","id":4410,"global_id":4410,"addr":{"addrvec":[{"type":"any","addr":"172.18.0.9:0","nonce":7}]}},"protocol":{"v2":{"state":"READY"}}}},
{"async_connection":{"state":"STATE_CONNECTION_ESTABLISHED","status":{"connected":true},"peer":{"type":"client","id":4207,"global_id":4207,"addr":{"addrvec":[{"type":"any","addr":"172.18.0.4:0","nonce":9}]}},"protocol":{"v2":{"state":"READY"}}}}],
"anon_conns":[{"state":"STATE_CLOSED","status":{"connected":false},"peer":{"type":"mon","id":-1,"global_id":0,"addr":{"addrvec":[{"type":"v2","addr":"0.0.0.0:0","nonce":0}]}}}]}}`)
	sessions, err := parseRBDMirrorSessions(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 3 || sessions[0].Address != "" || sessions[1].Address != "172.18.0.4" || sessions[1].GlobalID != 4207 || sessions[1].State != "READY" || !sessions[1].Connected || sessions[2].Address != "172.18.0.9" {
		t.Fatalf("sessions: %+v", sessions)
	}
	if !rbdMirrorPeerSession(sessions, "172.18.0.9") || rbdMirrorPeerSession(sessions, "172.18.0.5") {
		t.Fatal("peer session attribution differs")
	}
	wrapped := append(append([]byte(`{"status":`), raw...), '}')
	if again, err := parseRBDMirrorSessions(wrapped); err != nil || len(again) != 3 {
		t.Fatal("tell-wrapped dump", err, again)
	}
	if _, err := parseRBDMirrorSessions([]byte(`{"name":"client"}`)); err == nil {
		t.Fatal("dump without a messenger admitted")
	}
}

func TestRBDMirrorMonSessionAttribution(t *testing.T) {
	raw := []byte(`[{"name":"client.4410","entity_name":"client.rbd-mirror-peer","addrs":{"addrvec":[{"type":"any","addr":"172.18.0.9:0","nonce":7}]},"socket_addr":{"type":"any","addr":"172.18.0.9:43120","nonce":7},"global_id":4410},
{"name":"client.4207","entity_name":"client.admin","addrs":{"addrvec":[{"type":"any","addr":"172.18.0.4:0","nonce":9}]},"socket_addr":{"type":"any","addr":"172.18.0.4:40000","nonce":9},"global_id":4207}]`)
	found, err := parseRBDMirrorMonSessions("a", raw, netip.MustParseAddr("172.18.0.9"))
	if err != nil || len(found) != 1 || found[0].Entity != "client.rbd-mirror-peer" || found[0].GlobalID != 4410 || found[0].Monitor != "a" {
		t.Fatal("MON session attribution", err, found)
	}
	if _, err := parseRBDMirrorMonSessions("a", []byte(`{}`), netip.MustParseAddr("172.18.0.9")); err == nil {
		t.Fatal("malformed MON sessions admitted")
	}
}

func TestRBDMirrorProgressAndDiff(t *testing.T) {
	p, err := parseRBDMirrorProgress("up+replaying", `replaying, {"bytes_per_second":0.0,"last_snapshot_bytes":1048576,"local_snapshot_timestamp":1700000002,"remote_snapshot_timestamp":1700000002,"replay_state":"idle"}`)
	if err != nil || p.State != "up+replaying" || p.Local != p.Remote || p.LastSnapshotBytes != 1<<20 || p.ReplayState != "idle" {
		t.Fatal("progress", err, p)
	}
	if _, err := parseRBDMirrorProgress("up+starting_replay", "starting replay"); err == nil {
		t.Fatal("status without snapshot progress admitted")
	}
	patch := []byte{1, 2, 3}
	diff := rbdMirrorDiff(8, 4, patch)
	if !bytes.HasPrefix(diff, []byte("rbd diff v1\ns")) || binary.LittleEndian.Uint64(diff[13:]) != 8 || diff[21] != 'w' ||
		binary.LittleEndian.Uint64(diff[22:]) != 4 || binary.LittleEndian.Uint64(diff[30:]) != 3 || !bytes.Equal(diff[38:41], patch) || diff[41] != 'e' || len(diff) != 42 {
		t.Fatalf("diff stream %q", diff)
	}
	if digest, err := rbdMirrorParseDigest([]byte(rbdMirrorDigest(patch) + "  -\n")); err != nil || digest != rbdMirrorDigest(patch) {
		t.Fatal("export digest", err, digest)
	}
	if _, err := rbdMirrorParseDigest([]byte("\n")); err == nil {
		t.Fatal("empty export digest admitted")
	}
	before := rbdMirrorPayload(16, rbdMirrorSeedBefore)
	if before[0] != byte(rbdMirrorSeedBefore%251+1) || before[1] != byte((37+rbdMirrorSeedBefore)%251+1) {
		t.Fatal("payload formula differs", before)
	}
}

func TestRBDMirrorTeardownIssuesOwnedPhasesWithoutInventory(t *testing.T) {
	var calls []string
	phases := func() []rbdMirrorPhase {
		var list []rbdMirrorPhase
		for _, name := range []string{"directed fault restore", "RBD mirror termination", "destination cluster termination"} {
			list = append(list, rbdMirrorPhase{name, func(context.Context) error { calls = append(calls, name); return nil }})
		}
		return list
	}
	unavailable := errors.New("Docker engine unavailable")
	broken := func(context.Context) (rbdMirrorEngine, error) { return nil, unavailable }

	// Both owned handles are terminated even though removal cannot be
	// confirmed independently, and the failure is reported.
	s := &rbdMirrorScope{}
	s.receipt.Destination.Network = "destination"
	err := s.teardown(context.Background(), phases(), []string{"daemon"}, broken)
	if !errors.Is(err, unavailable) || !strings.Contains(err.Error(), "cannot be independently confirmed") {
		t.Fatal("inventory failure not reported", err)
	}
	if strings.Join(calls, ",") != "directed fault restore,RBD mirror termination,destination cluster termination" {
		t.Fatal("owned teardown skipped without the inventory", calls)
	}
	if !s.finished || !s.receipt.Cleanup.Attempted || s.receipt.Cleanup.Confirmed {
		t.Fatalf("teardown state after issuing every phase: finished=%t cleanup=%+v", s.finished, s.receipt.Cleanup)
	}
	// Every phase was issued once; the fallback issues nothing again.
	if err := s.teardown(context.Background(), phases(), nil, broken); err != nil || len(calls) != 3 {
		t.Fatal("finished teardown reissued a phase", err, calls)
	}

	// Phases not reached before the bound ends stay for the fallback, which
	// issues only those.
	calls = nil
	s = &rbdMirrorScope{issued: map[string]bool{"directed fault restore": true}}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.teardown(ended, phases(), nil, broken); !errors.Is(err, context.Canceled) || s.finished || len(calls) != 0 {
		t.Fatal("unreached phases", err, s.finished, calls)
	}
	if err := s.teardown(context.Background(), phases(), nil, broken); !errors.Is(err, unavailable) || !s.finished ||
		strings.Join(calls, ",") != "RBD mirror termination,destination cluster termination" {
		t.Fatal("fallback did not issue exactly the unreached phases", err, s.finished, calls)
	}
}

func TestRBDMirrorHelperCountIsScopedToTheLeaseTarget(t *testing.T) {
	helper := func(image, mode string, state container.ContainerState) container.Summary {
		s := container.Summary{ImageID: image, State: state}
		s.HostConfig.NetworkMode = mode
		return s
	}
	const image, osd = "sha256:netem", "osd-container"
	unrelated := []container.Summary{
		// A stopped helper of the same image that another test left for an
		// unrelated target, and a running one for another target.
		helper(image, "container:other-osd", container.StateExited),
		helper(image, "container:other-test", container.StateRunning),
		// Another image in the OSD's namespace, and the bridge mode.
		helper("sha256:other", "container:"+osd, container.StateRunning),
		helper(image, "bridge", container.StateCreated),
	}
	if n := rbdMirrorScopedHelpers(unrelated, image, osd); n != 0 {
		t.Fatal("unrelated helpers counted for the lease", n)
	}
	owned := append(unrelated, helper(image, "container:"+osd, container.StateExited), helper(image, "container:"+osd, container.StateRunning))
	if n := rbdMirrorScopedHelpers(owned, image, osd); n != 2 {
		t.Fatal("the lease's own helpers, running or not, were not counted", n)
	}
}

func TestRBDMirrorSourcePeerClient(t *testing.T) {
	raw := []byte(`{"mode":"image","site_name":"destination","peers":[{"uuid":"5f1a0f3c-2c39-4b36-9b54-1f0c6c0d6a11","direction":"rx-only","site_name":"source","mirror_uuid":"","client_name":"client.rbd-mirror-peer"}]}`)
	if client, err := parseRBDMirrorPeerClient(raw); err != nil || client != "client.rbd-mirror-peer" {
		t.Fatal("receiving peer client", err, client)
	}
	for _, bad := range []string{
		`{"peers":[]}`,
		`{"peers":[{"direction":"tx-only","client_name":"client.rbd-mirror-peer"}]}`,
		`{"peers":[{"direction":"rx-only","client_name":""}]}`,
		`{"peers":[{"direction":"rx-only","client_name":"client."}]}`,
		`{"peers":[{"direction":"rx-only","client_name":"client.a"},{"direction":"rx-tx","client_name":"client.b"}]}`,
		`[]`,
	} {
		if client, err := parseRBDMirrorPeerClient([]byte(bad)); err == nil {
			t.Fatal("ambiguous or absent receiving peer admitted", bad, client)
		}
	}
}

// The snapshot listings keep each snapshot's namespace, and a group-namespace
// snapshot's group pool, group and group snapshot.
func TestRBDMirrorSnapshotListing(t *testing.T) {
	listing := []byte(`[{"id":4,"name":".group.2_ab_cd","size":4194304,"protected":"false","timestamp":"Mon Nov 30 10:00:00 2026",` +
		`"namespace":{"type":"group","pool":"msgr-mirror","group":"msgr-mirror-group","group snap":"msgr-mirror-gsnap"}},` +
		`{"id":5,"name":".mirror.primary.x.y","size":4194304,"namespace":{"type":"mirror","state":"primary","complete":true}}]`)
	snaps, err := parseRBDMirrorSnaps(listing)
	if err != nil || len(snaps) != 2 || snaps[0] != (rbdMirrorSnap{ID: 4, Name: ".group.2_ab_cd", Namespace: "group", GroupPool: "msgr-mirror", Group: "msgr-mirror-group",
		GroupSnapshot: "msgr-mirror-gsnap"}) || snaps[1] != (rbdMirrorSnap{ID: 5, Name: ".mirror.primary.x.y", Namespace: "mirror"}) {
		t.Fatal("snapshot listing projection differs", snaps, err)
	}
	if snaps, err := parseRBDMirrorSnaps([]byte("[]")); err != nil || snaps == nil || len(snaps) != 0 {
		t.Fatal("empty snapshot listing differs", snaps, err)
	}
	if _, err := parseRBDMirrorSnaps([]byte("{")); err == nil {
		t.Fatal("malformed snapshot listing accepted")
	}
}

// The journal phase polls until the destination names every group-namespace
// snapshot of the source, and keeps the stderr of the listing as lines.
func TestRBDMirrorJournalGroupHelpers(t *testing.T) {
	source := []rbdMirrorSnap{{ID: 4, Name: ".group.2_ab_cd", Namespace: "group", GroupPool: "msgr-mirror", Group: "msgr-mirror-jgroup", GroupSnapshot: "msgr-mirror-jgsnap"}}
	replayed := []rbdMirrorSnap{{ID: 3, Name: ".group.2_ab_cd", Namespace: "group"}}
	if !rbdMirrorSnapNamed(replayed, source) {
		t.Fatal("replayed member snapshot not recognized")
	}
	for name, tc := range map[string]struct{ destination, source []rbdMirrorSnap }{
		"not yet replayed":           {nil, source},
		"another name":               {[]rbdMirrorSnap{{ID: 3, Name: ".group.2_ab_ef", Namespace: "group"}}, source},
		"no group snapshot to await": {replayed, []rbdMirrorSnap{{ID: 5, Name: ".mirror.primary.x", Namespace: "mirror"}}},
	} {
		if rbdMirrorSnapNamed(tc.destination, tc.source) {
			t.Fatal(name, "admitted")
		}
	}
	lines := rbdMirrorStderrLines([]byte("\n  a -1 librbd: failed to retrieve group name: (2) No such file or directory \n\nb\n"))
	if len(lines) != 2 || lines[0] != "a -1 librbd: failed to retrieve group name: (2) No such file or directory" || lines[1] != "b" {
		t.Fatal("stderr lines differ", lines)
	}
	if lines := rbdMirrorStderrLines(nil); lines == nil || len(lines) != 0 {
		t.Fatal("empty stderr differs", lines)
	}
	if lines := rbdMirrorStderrLines(bytes.Repeat([]byte("x\n"), 40)); len(lines) != 16 {
		t.Fatal("stderr lines exceed their bound", len(lines))
	}
}

// The journal status projection requires every field of `rbd journal
// status --format json` and finds the settled state only with the image
// client and one peer at the same newest position.
func TestRBDMirrorJournalStatusProjection(t *testing.T) {
	const raw = `{"minimum_set":0,"active_set":0,"registered_clients":[
{"id":"","data":"0000","commit_position":{"object_positions":[{"object_number":1,"tag_tid":3,"entry_tid":9},{"object_number":0,"tag_tid":3,"entry_tid":8}]},"state":"connected"},
{"id":"6a2f","data":"0101","commit_position":{"object_positions":[{"object_number":1,"tag_tid":3,"entry_tid":9}]},"state":"connected"}]}`
	s, err := parseRBDMirrorJournalStatus([]byte(raw))
	if err != nil || len(s.Clients) != 2 || s.client("") == nil || s.peer() == nil || s.peer().ID != "6a2f" || !s.settled() ||
		s.client("").Positions[1] != (rbdMirrorJournalPosition{0, 3, 8}) {
		t.Fatal("journal status projection differs", s, err)
	}
	behind := strings.Replace(raw, `"object_positions":[{"object_number":1,"tag_tid":3,"entry_tid":9}]}`, `"object_positions":[{"object_number":0,"tag_tid":3,"entry_tid":8}]}`, 1)
	if s, err := parseRBDMirrorJournalStatus([]byte(behind)); err != nil || s.settled() {
		t.Fatal("a peer behind the image client is settled", s, err)
	}
	third := strings.Replace(raw, `"state":"connected"}]}`, `"state":"connected"},{"id":"7b","data":"","commit_position":{"object_positions":[]},"state":"connected"}]}`, 1)
	if s, err := parseRBDMirrorJournalStatus([]byte(third)); err != nil || s.peer() != nil || s.settled() {
		t.Fatal("two peers are settled", s, err)
	}
	for _, bad := range []string{
		strings.Replace(raw, `"minimum_set":0,`, ``, 1),
		strings.Replace(raw, `"id":"",`, ``, 1),
		strings.Replace(raw, `"tag_tid":3,"entry_tid":9},{`, `"entry_tid":9},{`, 1),
		strings.Replace(raw, `"commit_position":{"object_positions":[{"object_number":1,"tag_tid":3,"entry_tid":9}]},`, ``, 1),
		`[]`,
	} {
		if _, err := parseRBDMirrorJournalStatus([]byte(bad)); err == nil {
			t.Fatal("malformed journal status accepted", bad)
		}
	}
}

// TestRBDMirrorSampleWindowTakesTheMinimum covers the cut sampling: slow
// samples, which once left a 30 s window with 3 samples, still yield the
// minimum count and the whole window, and fast ones never run ahead of the
// schedule. Every check is a lower bound measured from a time taken before
// sampleWindow starts its own clock, so neither a loaded host nor a delayed
// first sample can fail it.
func TestRBDMirrorSampleWindowTakesTheMinimum(t *testing.T) {
	synctest.Test(t, testRBDMirrorSampleWindowTakesTheMinimum)
}
func testRBDMirrorSampleWindowTakesTheMinimum(t *testing.T) {
	const window, every = 60 * time.Millisecond, 15 * time.Millisecond
	var origin time.Time
	var starts []time.Time
	run := func(sample func() error) (float64, error) {
		origin, starts = time.Now(), nil
		return sampleWindow(context.Background(), window, every, 4, func() error {
			starts = append(starts, time.Now())
			return sample()
		})
	}
	// The last sample begins at or after the end of the window.
	endObserved := func(name string) {
		t.Helper()
		if last := starts[len(starts)-1].Sub(origin); last < window {
			t.Fatalf("%s: the last sample began at %s, inside the %s window", name, last, window)
		}
	}
	slow := func() error {
		time.Sleep(25 * time.Millisecond)
		return nil
	}
	seconds, err := run(slow)
	if err != nil || len(starts) < 4 || seconds < window.Seconds() {
		t.Fatalf("slow samples: %d in %.3fs: %v", len(starts), seconds, err)
	}
	endObserved("slow samples")
	// One sample longer than the window still needs the minimum count.
	seconds, err = run(func() error {
		if len(starts) == 1 {
			time.Sleep(window + every)
		}
		return nil
	})
	if err != nil || len(starts) != 4 || seconds < window.Seconds() {
		t.Fatalf("one slow sample: %d in %.3fs: %v", len(starts), seconds, err)
	}
	endObserved("one slow sample")
	// A sample begun inside the window and returning after it does not
	// observe the end of the window, though it is the minimum's last.
	seconds, err = run(func() error {
		if len(starts) == 4 {
			time.Sleep(2 * every)
		}
		return nil
	})
	if err != nil || len(starts) < 4 || seconds < window.Seconds() {
		t.Fatalf("a sample across the end: %d in %.3fs: %v", len(starts), seconds, err)
	}
	endObserved("a sample across the end")
	// Instant samples never run ahead of the schedule.
	seconds, err = run(func() error { return nil })
	if err != nil || len(starts) < 4 || seconds < window.Seconds() {
		t.Fatalf("instant samples: %d in %.3fs: %v", len(starts), seconds, err)
	}
	endObserved("instant samples")
	for i, start := range starts {
		if offset := start.Sub(origin); offset < time.Duration(i)*every {
			t.Fatalf("sample %d at %s, before its scheduled %s", i, offset, time.Duration(i)*every)
		}
	}
	failed := errors.New("advanced")
	calls := 0
	if _, err := sampleWindow(context.Background(), window, every, 4, func() error {
		if calls++; calls == 2 {
			return failed
		}
		return nil
	}); !errors.Is(err, failed) || calls != 2 {
		t.Fatal("a failing sample did not end the window", calls, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sampleWindow(ctx, window, every, 4, func() error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal("a cancelled window kept sampling", err)
	}
	if _, err := sampleWindow(context.Background(), window, every, 0, slow); err == nil {
		t.Fatal("a window without a minimum accepted")
	}
}
