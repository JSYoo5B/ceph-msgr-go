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

// heartbeatMapState is one OSD of a native `osd dump`.
type heartbeatMapState struct {
	OSD    int    `json:"osd"`
	UUID   string `json:"uuid"`
	Up     int    `json:"up"`
	In     int    `json:"in"`
	UpFrom int    `json:"up_from"`
	DownAt int    `json:"down_at"`
}

type heartbeatMap struct {
	Epoch int                 `json:"epoch"`
	OSDs  []heartbeatMapState `json:"osds"`
}

func (m *heartbeatMap) osd(id int) (heartbeatMapState, bool) {
	if m == nil {
		return heartbeatMapState{}, false
	}
	for _, o := range m.OSDs {
		if o.OSD == id {
			return o, true
		}
	}
	return heartbeatMapState{}, false
}

// heartbeatReceipt is the fixture's osd-heartbeat-receipt.json
// (integration/fixture/osd_heartbeat.go): what the control saw, unjudged.
type heartbeatReceipt struct {
	Phase          string        `json:"phase"`
	Target         int           `json:"target"`
	ClusterNetwork bool          `json:"separate_cluster_network"`
	Grace          string        `json:"osd_heartbeat_grace"`
	MinReporters   string        `json:"mon_osd_min_down_reporters"`
	SubtreeLevel   string        `json:"mon_osd_reporter_subtree_level"`
	Before         *heartbeatMap `json:"before"`
	Down           *heartbeatMap `json:"down"`
	MarkedAfter    float64       `json:"marked_after_s"`
	Exited         bool          `json:"exited"`
	ExitCode       int           `json:"exit_code"`
	RebindLines    []string      `json:"rebind_lines"`
	ClusterLog     []string      `json:"cluster_log"`
	Restored       bool          `json:"restored"`
	Started        bool          `json:"started"`
	After          *heartbeatMap `json:"after"`
}

// heartbeatFailure is the MON's cluster log record of an OSD that its
// peers' heartbeat reports marked down (pinned
// ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc check_failure): the number
// of distinct reporter subtrees, their level, how long the failure was
// reported and the grace it was held against.
type heartbeatFailure struct {
	Reporters int     `json:"reporters"`
	Subtree   string  `json:"subtree"`
	After     float64 `json:"after_s"`
	Grace     float64 `json:"grace_s"`
	Line      string  `json:"line"`
}

var (
	heartbeatFailedLine = regexp.MustCompile(`cluster \[INF\] osd\.(\d+) failed \([^)]*\) \((\d+) reporters from different (\w+) after ([0-9.]+) >= grace ([0-9.]+)\)`)
	heartbeatDeadLine   = regexp.MustCompile(`cluster \[INF\] osd\.(\d+) marked itself dead as of e(\d+)`)
	heartbeatStillLine  = regexp.MustCompile(`cluster \[WRN\] Monitor daemon marked osd\.(\d+) down, but it is still running`)
)

// parseHeartbeatFailure returns the last failure record of osd in lines.
func parseHeartbeatFailure(lines []string, osd int) (heartbeatFailure, bool) {
	var found heartbeatFailure
	ok := false
	for _, line := range lines {
		match := heartbeatFailedLine.FindStringSubmatch(line)
		if match == nil || match[1] != strconv.Itoa(osd) {
			continue
		}
		reporters, err0 := strconv.Atoi(match[2])
		after, err1 := strconv.ParseFloat(match[4], 64)
		grace, err2 := strconv.ParseFloat(match[5], 64)
		if err0 != nil || err1 != nil || err2 != nil {
			continue
		}
		found, ok = heartbeatFailure{Reporters: reporters, Subtree: match[3], After: after, Grace: grace, Line: line}, true
	}
	return found, ok
}

// parseHeartbeatDead returns the epoch of the last "marked itself dead"
// record of osd, and whether the OSD reported that it was still running
// when it saw itself marked down.
func parseHeartbeatDead(lines []string, osd int) (epoch int, stillRunning, ok bool) {
	for _, line := range lines {
		if match := heartbeatStillLine.FindStringSubmatch(line); match != nil && match[1] == strconv.Itoa(osd) {
			stillRunning = true
		}
		if match := heartbeatDeadLine.FindStringSubmatch(line); match != nil && match[1] == strconv.Itoa(osd) {
			if e, err := strconv.Atoi(match[2]); err == nil {
				epoch, ok = e, true
			}
		}
	}
	return epoch, stillRunning, ok
}

// judgeHeartbeatCut checks the cut phase: every OSD was up before it, then a
// map marks the target down with the same UUID at an epoch after the one it
// came up in, while each peer stays up from the same epoch. It returns the
// target's down epoch.
func judgeHeartbeatCut(r heartbeatReceipt, peers []int) (int, error) {
	if r.Phase != "cut" || !r.ClusterNetwork || r.Before == nil || r.Down == nil {
		return 0, fmt.Errorf("not a cut on a separate cluster network: phase %q, separate %t", r.Phase, r.ClusterNetwork)
	}
	for _, o := range r.Before.OSDs {
		if o.Up != 1 || o.In != 1 {
			return 0, fmt.Errorf("osd.%d was not up and in before the cut: %+v", o.OSD, o)
		}
	}
	before, ok1 := r.Before.osd(r.Target)
	down, ok2 := r.Down.osd(r.Target)
	if !ok1 || !ok2 || down.Up != 0 || down.UUID == "" || down.UUID != before.UUID || down.DownAt <= before.UpFrom || r.Down.Epoch < down.DownAt {
		return 0, fmt.Errorf("osd.%d down %+v at map epoch %d, before %+v", r.Target, down, r.Down.Epoch, before)
	}
	for _, peer := range peers {
		was, ok1 := r.Before.osd(peer)
		now, ok2 := r.Down.osd(peer)
		if !ok1 || !ok2 || now.Up != 1 || now.UpFrom != was.UpFrom || now.UUID != was.UUID {
			return 0, fmt.Errorf("peer osd.%d changed while osd.%d was cut: %+v, before %+v", peer, r.Target, now, was)
		}
	}
	return down.DownAt, nil
}

// judgeHeartbeatExit checks the exit phase: the target's container stopped
// on its own and logged the failed rebind; the MON's failure record names
// at least mon_osd_min_down_reporters reporters counted at
// mon_osd_reporter_subtree_level, reported for at least the grace it was
// held against, which is not below osd_heartbeat_grace (the MON may lengthen
// it for laggy OSDs, mon_osd_adjust_heartbeat_grace); and the OSD said it
// was still running and marked itself dead as of the down epoch or a later
// one (the map it was handling).
func judgeHeartbeatExit(r heartbeatReceipt, downEpoch int) (heartbeatFailure, int, error) {
	if r.Phase != "exit" || !r.Exited || len(r.RebindLines) == 0 {
		return heartbeatFailure{}, 0, fmt.Errorf("osd.%d did not stop with a failed rebind: phase %q exited %t lines %q", r.Target, r.Phase, r.Exited, r.RebindLines)
	}
	if !strings.Contains(r.RebindLines[len(r.RebindLines)-1], "rebind cluster_messenger failed") {
		return heartbeatFailure{}, 0, errors.New("the rebind line does not name the cluster messenger")
	}
	grace, err1 := strconv.ParseFloat(r.Grace, 64)
	reporters, err2 := strconv.Atoi(r.MinReporters)
	if err1 != nil || err2 != nil || grace <= 0 || reporters < 1 || r.SubtreeLevel == "" {
		return heartbeatFailure{}, 0, fmt.Errorf("unusable settings: grace %q, reporters %q, level %q", r.Grace, r.MinReporters, r.SubtreeLevel)
	}
	failure, ok := parseHeartbeatFailure(r.ClusterLog, r.Target)
	if !ok || failure.Reporters < reporters || failure.Subtree != r.SubtreeLevel || failure.Grace < grace || failure.After < failure.Grace {
		return failure, 0, fmt.Errorf("no failure record of osd.%d with %d reporters from different %s held for the %v s grace: %+v", r.Target, reporters, r.SubtreeLevel, grace, failure)
	}
	dead, stillRunning, ok := parseHeartbeatDead(r.ClusterLog, r.Target)
	if !ok || !stillRunning || dead < downEpoch {
		return failure, dead, fmt.Errorf("osd.%d dead as of e%d (found %t, still running %t), marked down at e%d", r.Target, dead, ok, stillRunning, downEpoch)
	}
	return failure, dead, nil
}

// judgeHeartbeatRestore checks the restore phase: the endpoint was restored
// and the container started, and a map has the same OSD up from an epoch
// after its down epoch.
func judgeHeartbeatRestore(r heartbeatReceipt, uuid string, downEpoch int) (heartbeatMapState, error) {
	after, ok := r.After.osd(r.Target)
	if r.Phase != "restore" || !r.Restored || !r.Started || !ok || after.Up != 1 || after.UUID != uuid || after.UpFrom <= downEpoch {
		return after, fmt.Errorf("osd.%d after the restore: phase %q restored %t started %t, %+v (uuid %s, down at e%d)", r.Target, r.Phase, r.Restored, r.Started, after, uuid, downEpoch)
	}
	return after, nil
}

// heartbeatControl sends one request of the fixture's osd-heartbeat control
// and returns its receipt.
func heartbeatControl(t *testing.T, ctx context.Context, action string, target int32) heartbeatReceipt {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if err := testcluster.RequestControl(ctx, dir, "osd-heartbeat", "osd-heartbeat-completed", action, strconv.Itoa(int(target))); err != nil {
		t.Fatalf("osd-heartbeat %s osd.%d: %v", action, target, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "osd-heartbeat-receipt.json"))
	var r heartbeatReceipt
	if err != nil || json.Unmarshal(data, &r) != nil || r.Target != int(target) {
		t.Fatalf("osd-heartbeat %s receipt: %v %.512s", action, err, data)
	}
	return r
}

// TestCephOSDHeartbeatClusterNetworkIntegration replays the fixture
// provider's cluster-network heartbeat recipe (ceph-testcontainers-go
// v1.0.1, internal/integration/osd_heartbeat_topology_integration_helpers_test.go)
// on this fixture's three BlueStore OSDs with a separate cluster network,
// with Go I/O before, during and after the fault. An owned one-PG pool of
// size 3 and min_size 2 gets four natively seeded objects and two Go writes.
// The fixture cuts the cluster endpoint of the pool's last non-primary acting
// OSD, and the test requires (judgeHeartbeatCut, judgeHeartbeatExit,
// judgeHeartbeatRestore):
//
//   - a newer map that marks it down with the same UUID while both peers stay
//     up from their epochs, then two Go writes accepted with the PG on the
//     remaining two OSDs and every object read back through Go and natively;
//   - the MON's failure record with enough reporters at the configured
//     subtree level, held for the heartbeat grace; the OSD's own report that
//     it was still running and its dead mark as of the down epoch or later;
//     its container stopped on its own with the failed cluster-messenger
//     rebind logged (nothing stops it);
//   - after the endpoint is restored and the container started, the same
//     UUID up from a later epoch, every PG clean, two more Go writes and every
//     object read back through Go and natively.
//
// The fixture's CRUSH map has no host buckets, so each reporting OSD counts
// as its own subtree (OSDMonitor::check_failure falls back to the OSD). Not
// established: a daemon that keeps running under packet loss, the heartbeat
// messages themselves (the product has no OSD role), and other topologies.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdheartbeatclusternetwork key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-heartbeat
//scenario:row osd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdheartbeatclusternetwork key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-heartbeat
//scenario:covers Daemon-to-daemon
//scenario:covers CLIENT to OSD
//fixture:isolated cuts one OSD's cluster endpoint until the OSD exits, then restores the endpoint and starts it
func TestCephOSDHeartbeatClusterNetworkIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_TEST_OSD_REPLICAS") != "3" || os.Getenv("CEPH_MSGR_TEST_OSD_STORE") != "bluestore" {
		t.Skip("requires the three-BlueStore-OSD fixture")
	}
	fixture, request, hash := osdFixture, osdObjectRequest, false
	if isReplicatedPGFixtureProfile() {
		fixture, request, hash = replicatedPGFixture, replicatedPGRequest, true
	}
	c, _, _, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Second)
	defer cancel()
	if !osdPathAdmitted(t, ctx, "osd-heartbeat") {
		t.Skip("requires capability osd-heartbeat, the separate cluster network")
	}
	r := &recoveryRun{t: t, ctx: ctx, c: c, request: request, width: 3, contents: map[string][]byte{}}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		if removed := nativePool(t, cleanup, "cleanup", nil); !removed.PoolsRemoved {
			t.Error("owned pool was not removed")
		}
	})
	created := nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 1, "hashpspool": hash, "size": 3, "min_size": 2})
	if created.PGNum != 1 || created.Size != 3 || created.MinSize != 2 || created.PoolType != 1 {
		t.Fatalf("owned pool is not replicated size 3 min_size 2 with one PG: %+v", created)
	}
	for i := range 4 {
		name := fmt.Sprintf("seed-%d", i)
		poolSeed(t, ctx, 1, name, "", recoveryContent(name), nil)
		r.contents[name] = recoveryContent(name)
	}
	origin := poolPlace(t, ctx, 1, "seed-0", "")
	r.pgid = origin.PGID
	healthy := r.wait("clean on every OSD", origin.PrimaryID, r.clean)
	target := healthy.Acting[len(healthy.Acting)-1]
	var peers []int
	for _, osd := range healthy.Acting {
		if osd != target {
			peers = append(peers, int(osd))
		}
	}
	if target == origin.PrimaryID || len(peers) != 2 {
		t.Fatalf("no non-primary target in acting %v (primary osd.%d)", healthy.Acting, origin.PrimaryID)
	}
	for i := range 2 {
		r.write(fmt.Sprintf("before-%d", i))
	}
	r.readAll("before the cut")

	cut := heartbeatControl(t, ctx, "cut", target)
	downEpoch, err := judgeHeartbeatCut(cut, peers)
	if err != nil {
		t.Fatal(err)
	}
	uuid := func() string { s, _ := cut.Before.osd(int(target)); return s.UUID }()
	t.Logf("osd.%d marked down at e%d %v s after its cluster endpoint was cut; peers %v unchanged", target, downEpoch, cut.MarkedAfter, peers)
	r.wait("active on the two remaining OSDs", origin.PrimaryID, func(q pgRecoveryQuery) bool {
		return strings.HasPrefix(q.State, "active") && !slices.Contains(q.Acting, target) && len(q.Acting) == 2
	})
	for i := range 2 {
		r.write(fmt.Sprintf("down-%d", i))
	}
	r.readAll("with the target marked down")

	exit := heartbeatControl(t, ctx, "exit", target)
	failure, dead, err := judgeHeartbeatExit(exit, downEpoch)
	if err != nil {
		t.Fatalf("%v\n%s", err, strings.Join(exit.ClusterLog, "\n"))
	}
	t.Logf("MON: %s", failure.Line)
	t.Logf("osd.%d exited with code %d: %s", target, exit.ExitCode, exit.RebindLines[len(exit.RebindLines)-1])

	restored := heartbeatControl(t, ctx, "restore", target)
	after, err := judgeHeartbeatRestore(restored, uuid, downEpoch)
	if err != nil {
		t.Fatal(err)
	}
	if err := fixtureControl(ctx, "verify", "osd-ready", "clean"); err != nil {
		t.Fatal("every OSD up and every PG clean after the restart:", err)
	}
	r.wait("clean on every OSD again", origin.PrimaryID, r.clean)
	for i := range 2 {
		r.write(fmt.Sprintf("restored-%d", i))
	}
	r.readAll("after the restart")
	receipt, err := json.Marshal(map[string]any{"target": target, "peers": peers, "uuid": uuid, "osd_heartbeat_grace": cut.Grace,
		"mon_osd_min_down_reporters": cut.MinReporters, "mon_osd_reporter_subtree_level": cut.SubtreeLevel, "down_epoch": downEpoch,
		"marked_after_s": cut.MarkedAfter, "failure": failure, "dead_epoch": dead, "exit_code": exit.ExitCode,
		"rebind_failure": exit.RebindLines[len(exit.RebindLines)-1], "up_from_after": after.UpFrom, "objects": len(r.contents)})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("OSD_HEARTBEAT_GO_RECEIPT %s", receipt)
}

// Cluster log lines where osd.2's cluster network was cut and e19 marked it
// down. The failure record is the one the provider recipe logged on
// quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9;
// the other lines are the provider's parser sample
// (internal/integration/osd_heartbeat_fixture_test.go, v1.0.1) with their
// time stamps and the epoch changed to that run's.
var heartbeatClusterLogSample = []string{
	"2026-12-01T07:11:02.216817+0000 mon.a (mon.0) 179 : cluster [INF] osd.2 failed (root=default,host=osd-2) (2 reporters from different host after 29.000055 >= grace 20.000000)",
	"2026-12-01T07:11:03.293074+0000 mon.a (mon.0) 180 : cluster [WRN] Health check failed: 1 osds down (OSD_DOWN)",
	"2026-12-01T07:11:03.314228+0000 osd.2 (osd.2) 4 : cluster [WRN] Monitor daemon marked osd.2 down, but it is still running",
	"2026-12-01T07:11:03.314536+0000 mon.a (mon.0) 182 : cluster [INF] osd.2 marked itself dead as of e19",
}

func heartbeatSampleReceipt() (heartbeatReceipt, []int) {
	state := func(osd, up, upFrom, downAt int) heartbeatMapState {
		return heartbeatMapState{OSD: osd, UUID: fmt.Sprintf("uuid-%d", osd), Up: up, In: 1, UpFrom: upFrom, DownAt: downAt}
	}
	return heartbeatReceipt{Phase: "cut", Target: 2, ClusterNetwork: true, Grace: "20", MinReporters: "2", SubtreeLevel: "host",
		Before:      &heartbeatMap{Epoch: 18, OSDs: []heartbeatMapState{state(0, 1, 6, 0), state(1, 1, 8, 0), state(2, 1, 10, 0)}},
		Down:        &heartbeatMap{Epoch: 19, OSDs: []heartbeatMapState{state(0, 1, 6, 0), state(1, 1, 8, 0), state(2, 0, 10, 19)}},
		RebindLines: []string{"osd.2 19 _committed_osd_maps marked down: rebind cluster_messenger failed"},
		ClusterLog:  heartbeatClusterLogSample, Exited: true,
		After: &heartbeatMap{Epoch: 23, OSDs: []heartbeatMapState{state(0, 1, 6, 0), state(1, 1, 8, 0), state(2, 1, 22, 19)}},
	}, []int{0, 1}
}

func TestHeartbeatJudgesTheProviderRecipe(t *testing.T) {
	r, peers := heartbeatSampleReceipt()
	down, err := judgeHeartbeatCut(r, peers)
	if err != nil || down != 19 {
		t.Fatal("cut:", down, err)
	}
	r.Phase = "exit"
	failure, dead, err := judgeHeartbeatExit(r, down)
	if err != nil || failure.Reporters != 2 || failure.Subtree != "host" || failure.After != 29.000055 || failure.Grace != 20 || dead != 19 {
		t.Fatal("exit:", failure, dead, err)
	}
	r.Phase, r.Restored, r.Started = "restore", true, true
	if after, err := judgeHeartbeatRestore(r, "uuid-2", down); err != nil || after.UpFrom != 22 {
		t.Fatal("restore:", after, err)
	}

	// Each change breaks one condition.
	cuts := map[string]func(*heartbeatReceipt, *[]int){
		"single network":       func(r *heartbeatReceipt, _ *[]int) { r.ClusterNetwork = false },
		"another phase":        func(r *heartbeatReceipt, _ *[]int) { r.Phase = "exit" },
		"down before":          func(r *heartbeatReceipt, _ *[]int) { r.Before.OSDs[0].Up = 0 },
		"still up":             func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].Up = 1 },
		"another uuid":         func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].UUID = "other" },
		"down before up":       func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 9 },
		"peer went down":       func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[1].Up = 0 },
		"peer restarted":       func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[0].UpFrom = 19 },
		"unknown peer":         func(_ *heartbeatReceipt, p *[]int) { *p = []int{0, 3} },
		"map older than down":  func(r *heartbeatReceipt, _ *[]int) { r.Down.Epoch = 18 },
		"no map after the cut": func(r *heartbeatReceipt, _ *[]int) { r.Down = nil },
	}
	for name, change := range cuts {
		r, peers := heartbeatSampleReceipt()
		change(&r, &peers)
		if _, err := judgeHeartbeatCut(r, peers); err == nil {
			t.Error("cut accepted:", name)
		}
	}
	replace := func(old, new string) func(*heartbeatReceipt) {
		return func(r *heartbeatReceipt) {
			lines := slices.Clone(r.ClusterLog)
			for i := range lines {
				lines[i] = strings.Replace(lines[i], old, new, 1)
			}
			r.ClusterLog = lines
		}
	}
	exits := map[string]func(*heartbeatReceipt){
		"still running":          func(r *heartbeatReceipt) { r.Exited = false },
		"no rebind line":         func(r *heartbeatReceipt) { r.RebindLines = nil },
		"another rebind":         func(r *heartbeatReceipt) { r.RebindLines = []string{"rebind public_messenger failed"} },
		"one reporter":           replace("(2 reporters", "(1 reporters"),
		"another level":          replace("different host", "different rack"),
		"before the grace":       replace("after 29.000055", "after 19.5"),
		"shorter grace":          replace("grace 20.000000", "grace 10.000000"),
		"warning record":         replace("cluster [INF] osd.2 failed", "cluster [WRN] osd.2 failed"),
		"another OSD's failure":  replace("osd.2 failed", "osd.12 failed"),
		"not still running":      replace("but it is still running", "and it stopped"),
		"dead before the down":   replace("as of e19", "as of e18"),
		"no dead record":         replace("marked itself dead", "marked itself out"),
		"unparsable grace value": func(r *heartbeatReceipt) { r.Grace = "twenty" },
	}
	for name, change := range exits {
		r, _ := heartbeatSampleReceipt()
		r.Phase = "exit"
		change(&r)
		if _, _, err := judgeHeartbeatExit(r, 19); err == nil {
			t.Error("exit accepted:", name)
		}
	}
	// A lengthened grace that the failure outlasted is the MON's own
	// adjustment and is accepted.
	r, _ = heartbeatSampleReceipt()
	r.Phase = "exit"
	replace("grace 20.000000", "grace 25.500000")(&r)
	if _, _, err := judgeHeartbeatExit(r, 19); err != nil {
		t.Error("an adjusted grace was refused:", err)
	}
	restores := map[string]func(*heartbeatReceipt){
		"not restored":     func(r *heartbeatReceipt) { r.Restored = false },
		"not started":      func(r *heartbeatReceipt) { r.Started = false },
		"still down":       func(r *heartbeatReceipt) { r.After.OSDs[2].Up = 0 },
		"another uuid":     func(r *heartbeatReceipt) { r.After.OSDs[2].UUID = "other" },
		"up from the down": func(r *heartbeatReceipt) { r.After.OSDs[2].UpFrom = 19 },
		"no map":           func(r *heartbeatReceipt) { r.After = nil },
	}
	for name, change := range restores {
		r, _ := heartbeatSampleReceipt()
		r.Phase, r.Restored, r.Started = "restore", true, true
		change(&r)
		if _, err := judgeHeartbeatRestore(r, "uuid-2", 19); err == nil {
			t.Error("restore accepted:", name)
		}
	}
	// The last record wins when an OSD is marked down twice.
	twice := append(slices.Clone(heartbeatClusterLogSample), strings.Replace(heartbeatClusterLogSample[0], "after 29.000055", "after 41.5", 1),
		strings.Replace(heartbeatClusterLogSample[3], "e19", "e21", 1))
	if f, _ := parseHeartbeatFailure(twice, 2); f.After != 41.5 {
		t.Error("last failure record:", f)
	}
	if e, _, _ := parseHeartbeatDead(twice, 2); e != 21 {
		t.Error("last dead record:", e)
	}
}
