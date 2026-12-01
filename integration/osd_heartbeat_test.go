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
	CutStartedAt   time.Time     `json:"cut_started_at"`
	Down           *heartbeatMap `json:"down"`
	DownSeenAt     time.Time     `json:"down_seen_at"`
	MarkedAfter    float64       `json:"marked_after_s"`
	Exited         bool          `json:"exited"`
	ExitSeenAt     time.Time     `json:"exit_seen_at"`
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

// heartbeatWindow is the fixture's clock reading around one cut: from just
// before the endpoint was interrupted to the reads that saw the down map and
// the stopped container. A record outside it is not this cut's.
type heartbeatWindow struct{ from, until time.Time }

func (w heartbeatWindow) String() string {
	return w.from.Format(time.RFC3339Nano) + " .. " + w.until.Format(time.RFC3339Nano)
}

// heartbeatLogTime reads the time stamp that begins a cluster log entry
// ("2026-12-01T07:22:51.001670+0000 mon.a ...") or a daemon log line
// ("2026-12-01T07:23:01.371+0000 7062da629640 -1 osd.0 ...").
func heartbeatLogTime(line string) (time.Time, error) {
	field, _, _ := strings.Cut(strings.TrimSpace(line), " ")
	at, err := time.Parse("2006-01-02T15:04:05.999999999-0700", field)
	if err != nil {
		return time.Time{}, fmt.Errorf("log line without a usable time stamp: %.120q", line)
	}
	return at, nil
}

// heartbeatRecords returns, in order, the matches of pattern for osd whose
// time stamps fall in w, each with its whole line appended. A matching line without a usable time stamp makes
// the attribution inconclusive and is an error; a match outside w is
// another event's and is left out.
func heartbeatRecords(lines []string, pattern *regexp.Regexp, osd int, w heartbeatWindow) ([][]string, error) {
	var found [][]string
	for _, line := range lines {
		match := pattern.FindStringSubmatch(line)
		if match == nil || match[1] != strconv.Itoa(osd) {
			continue
		}
		at, err := heartbeatLogTime(line)
		if err != nil {
			return nil, err
		}
		if !at.Before(w.from) && !at.After(w.until) {
			found = append(found, append(match, line))
		}
	}
	return found, nil
}

// parseHeartbeatFailure returns the last failure record of osd logged in w.
func parseHeartbeatFailure(lines []string, osd int, w heartbeatWindow) (heartbeatFailure, bool, error) {
	matches, err := heartbeatRecords(lines, heartbeatFailedLine, osd, w)
	if err != nil || len(matches) == 0 {
		return heartbeatFailure{}, false, err
	}
	match := matches[len(matches)-1]
	reporters, err0 := strconv.Atoi(match[2])
	after, err1 := strconv.ParseFloat(match[4], 64)
	grace, err2 := strconv.ParseFloat(match[5], 64)
	if err := errors.Join(err0, err1, err2); err != nil {
		return heartbeatFailure{}, false, err
	}
	return heartbeatFailure{Reporters: reporters, Subtree: match[3], After: after, Grace: grace, Line: match[len(match)-1]}, true, nil
}

// parseHeartbeatDead returns the epoch of the last "marked itself dead"
// record of osd logged in w, and whether the OSD reported in w that it was
// still running when it saw itself marked down.
func parseHeartbeatDead(lines []string, osd int, w heartbeatWindow) (epoch int, stillRunning, ok bool, err error) {
	still, err := heartbeatRecords(lines, heartbeatStillLine, osd, w)
	if err != nil {
		return 0, false, false, err
	}
	dead, err := heartbeatRecords(lines, heartbeatDeadLine, osd, w)
	if err != nil || len(dead) == 0 {
		return 0, len(still) != 0, false, err
	}
	epoch, err = strconv.Atoi(dead[len(dead)-1][2])
	return epoch, len(still) != 0, err == nil, err
}

// judgeHeartbeatCut checks the cut phase: every OSD was up in the map read
// just before the cut; the map read after it marks the target down with the
// same UUID, its down_at newer than that pre-cut map (so this is a new
// down transition, not an older one a later map still carries) and not
// newer than the map itself; and each peer stays up from the same epoch. It
// returns the target's down epoch.
func judgeHeartbeatCut(r heartbeatReceipt, peers []int) (int, error) {
	if r.Phase != "cut" || !r.ClusterNetwork || r.Before == nil || r.Down == nil {
		return 0, fmt.Errorf("not a cut on a separate cluster network: phase %q, separate %t", r.Phase, r.ClusterNetwork)
	}
	if r.CutStartedAt.IsZero() || r.DownSeenAt.Before(r.CutStartedAt) {
		return 0, fmt.Errorf("no cut window: started %v, down map read %v", r.CutStartedAt, r.DownSeenAt)
	}
	for _, o := range r.Before.OSDs {
		if o.Up != 1 || o.In != 1 {
			return 0, fmt.Errorf("osd.%d was not up and in before the cut: %+v", o.OSD, o)
		}
	}
	before, ok1 := r.Before.osd(r.Target)
	down, ok2 := r.Down.osd(r.Target)
	if !ok1 || !ok2 || down.Up != 0 || down.UUID == "" || down.UUID != before.UUID || down.DownAt <= before.UpFrom ||
		down.DownAt <= r.Before.Epoch || down.DownAt > r.Down.Epoch || before.UpFrom > r.Before.Epoch {
		return 0, fmt.Errorf("osd.%d down %+v at map epoch %d, before %+v at map epoch %d", r.Target, down, r.Down.Epoch, before, r.Before.Epoch)
	}
	for _, peer := range peers {
		was, ok1 := r.Before.osd(peer)
		now, ok2 := r.Down.osd(peer)
		if !ok1 || !ok2 || now.Up != 1 || now.UpFrom != was.UpFrom || now.UUID != was.UUID || now.DownAt != was.DownAt {
			return 0, fmt.Errorf("peer osd.%d changed while osd.%d was cut: %+v, before %+v", peer, r.Target, now, was)
		}
	}
	return down.DownAt, nil
}

// heartbeatRebindLine is the OSD's own log of the failed rebind, with the
// epoch of the map it was handling.
var heartbeatRebindLine = regexp.MustCompile(`osd\.(\d+) (\d+) _committed_osd_maps marked down: rebind cluster_messenger failed`)

// judgeHeartbeatExit checks the exit phase against the cut window: from
// just before the cut to the read that saw the down map for the MON's
// failure record, and to the read that saw the stopped container for the
// OSD's records. Only records logged in that window count; a matching
// record without a usable time stamp is refused as inconclusive. The
// container stopped on its own after logging the failed rebind while
// handling the down map or a later one; the MON's failure record names at
// least mon_osd_min_down_reporters reporters counted at
// mon_osd_reporter_subtree_level, reported for at least the grace it was
// held against, which is not below osd_heartbeat_grace (the MON may lengthen
// it for laggy OSDs, mon_osd_adjust_heartbeat_grace); and the OSD said it
// was still running and marked itself dead as of the down epoch or a later
// one (the map it was handling).
func judgeHeartbeatExit(r heartbeatReceipt, downEpoch int) (heartbeatFailure, int, error) {
	if r.Phase != "exit" || !r.Exited || len(r.RebindLines) == 0 {
		return heartbeatFailure{}, 0, fmt.Errorf("osd.%d did not stop with a failed rebind: phase %q exited %t lines %q", r.Target, r.Phase, r.Exited, r.RebindLines)
	}
	if r.CutStartedAt.IsZero() || r.DownSeenAt.Before(r.CutStartedAt) || r.ExitSeenAt.Before(r.DownSeenAt) {
		return heartbeatFailure{}, 0, fmt.Errorf("no cut window: started %v, down map read %v, exit read %v", r.CutStartedAt, r.DownSeenAt, r.ExitSeenAt)
	}
	marked := heartbeatWindow{r.CutStartedAt, r.DownSeenAt}
	exited := heartbeatWindow{r.CutStartedAt, r.ExitSeenAt}
	rebinds, err := heartbeatRecords(r.RebindLines, heartbeatRebindLine, r.Target, exited)
	if err != nil || len(rebinds) == 0 {
		return heartbeatFailure{}, 0, fmt.Errorf("no failed cluster-messenger rebind of osd.%d logged in %v: %v %q", r.Target, exited, err, r.RebindLines)
	}
	if epoch, err := strconv.Atoi(rebinds[len(rebinds)-1][2]); err != nil || epoch < downEpoch {
		return heartbeatFailure{}, 0, fmt.Errorf("osd.%d failed its rebind handling e%s, marked down at e%d", r.Target, rebinds[len(rebinds)-1][2], downEpoch)
	}
	grace, err1 := strconv.ParseFloat(r.Grace, 64)
	reporters, err2 := strconv.Atoi(r.MinReporters)
	if err1 != nil || err2 != nil || grace <= 0 || reporters < 1 || r.SubtreeLevel == "" {
		return heartbeatFailure{}, 0, fmt.Errorf("unusable settings: grace %q, reporters %q, level %q", r.Grace, r.MinReporters, r.SubtreeLevel)
	}
	failure, ok, err := parseHeartbeatFailure(r.ClusterLog, r.Target, marked)
	if err != nil || !ok || failure.Reporters < reporters || failure.Subtree != r.SubtreeLevel || failure.Grace < grace || failure.After < failure.Grace {
		return failure, 0, fmt.Errorf("no failure record of osd.%d logged in %v with %d reporters from different %s held for the %v s grace: %+v %v", r.Target, marked, reporters, r.SubtreeLevel, grace, failure, err)
	}
	dead, stillRunning, ok, err := parseHeartbeatDead(r.ClusterLog, r.Target, exited)
	if err != nil || !ok || !stillRunning || dead < downEpoch {
		return failure, dead, fmt.Errorf("osd.%d dead as of e%d in %v (found %t, still running %t), marked down at e%d: %v", r.Target, dead, exited, ok, stillRunning, downEpoch, err)
	}
	return failure, dead, nil
}

// judgeHeartbeatRestore checks the restore phase: the endpoint was restored
// and the container started, and the map read afterwards has the same OSD
// up from an epoch after both its down epoch and the epoch it marked itself
// dead as of, not newer than that map, with no down transition after the
// one of this cut (its down_at unchanged).
func judgeHeartbeatRestore(r heartbeatReceipt, uuid string, downEpoch, deadEpoch int) (heartbeatMapState, error) {
	after, ok := r.After.osd(r.Target)
	if r.Phase != "restore" || !r.Restored || !r.Started || !ok || after.Up != 1 || after.UUID != uuid || after.UpFrom <= downEpoch ||
		after.UpFrom <= deadEpoch || after.UpFrom > r.After.Epoch || after.DownAt != downEpoch {
		var epoch int
		if r.After != nil {
			epoch = r.After.Epoch
		}
		return after, fmt.Errorf("osd.%d after the restore: phase %q restored %t started %t, %+v at map epoch %d (uuid %s, down at e%d, dead as of e%d)",
			r.Target, r.Phase, r.Restored, r.Started, after, epoch, uuid, downEpoch, deadEpoch)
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
//   - a newer map that marks it down with the same UUID, its down_at newer
//     than the map read just before the cut, while both peers stay up from
//     their epochs, then two Go writes accepted with the PG on the
//     remaining two OSDs and every object read back through Go and natively;
//   - the MON's failure record with enough reporters at the configured
//     subtree level, held for the heartbeat grace; the OSD's own report that
//     it was still running and its dead mark as of the down epoch or later;
//     its container stopped on its own with the failed cluster-messenger
//     rebind logged (nothing stops it); each of these records time-stamped
//     inside this cut's window, from just before the cut to the read of the
//     down map (failure) or of the stopped container (the OSD's records);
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
	after, err := judgeHeartbeatRestore(restored, uuid, downEpoch, dead)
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
// down. The failure record and the rebind line are the ones the provider
// recipe logged on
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

const heartbeatRebindSample = "2026-12-01T07:11:13.008+0000 764c8e0dd640 -1 osd.2 19 _committed_osd_maps marked down: rebind cluster_messenger failed"

func heartbeatSampleReceipt() (heartbeatReceipt, []int) {
	state := func(osd, up, upFrom, downAt int) heartbeatMapState {
		return heartbeatMapState{OSD: osd, UUID: fmt.Sprintf("uuid-%d", osd), Up: up, In: 1, UpFrom: upFrom, DownAt: downAt}
	}
	at := func(clock string) time.Time {
		t, err := time.Parse(time.RFC3339Nano, "2026-12-01T"+clock+"Z")
		if err != nil {
			panic(err)
		}
		return t
	}
	return heartbeatReceipt{Phase: "cut", Target: 2, ClusterNetwork: true, Grace: "20", MinReporters: "2", SubtreeLevel: "host",
		CutStartedAt: at("07:10:32.5"), DownSeenAt: at("07:11:03.1"), ExitSeenAt: at("07:11:14.2"),
		Before:      &heartbeatMap{Epoch: 18, OSDs: []heartbeatMapState{state(0, 1, 6, 0), state(1, 1, 8, 0), state(2, 1, 10, 0)}},
		Down:        &heartbeatMap{Epoch: 19, OSDs: []heartbeatMapState{state(0, 1, 6, 0), state(1, 1, 8, 0), state(2, 0, 10, 19)}},
		RebindLines: []string{heartbeatRebindSample},
		ClusterLog:  slices.Clone(heartbeatClusterLogSample), Exited: true,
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
	if err != nil || failure.Reporters != 2 || failure.Subtree != "host" || failure.After != 29.000055 || failure.Grace != 20 || dead != 19 || failure.Line != heartbeatClusterLogSample[0] {
		t.Fatal("exit:", failure, dead, err)
	}
	r.Phase, r.Restored, r.Started = "restore", true, true
	if after, err := judgeHeartbeatRestore(r, "uuid-2", down, dead); err != nil || after.UpFrom != 22 {
		t.Fatal("restore:", after, err)
	}

	// Each change breaks one condition.
	cuts := map[string]func(*heartbeatReceipt, *[]int){
		"single network":             func(r *heartbeatReceipt, _ *[]int) { r.ClusterNetwork = false },
		"another phase":              func(r *heartbeatReceipt, _ *[]int) { r.Phase = "exit" },
		"down before":                func(r *heartbeatReceipt, _ *[]int) { r.Before.OSDs[0].Up = 0 },
		"still up":                   func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].Up = 1 },
		"another uuid":               func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].UUID = "other" },
		"down before up":             func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 9 },
		"down_at older than the cut": func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 17 },
		"down_at of the pre-cut map": func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 18 },
		"down_at newer than its map": func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[2].DownAt = 20 },
		"up_from newer than its map": func(r *heartbeatReceipt, _ *[]int) {
			r.Before.OSDs[2].UpFrom, r.Down.OSDs[2].UpFrom = 18, 18
			r.Before.Epoch = 17
		},
		"peer went down":               func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[1].Up = 0 },
		"peer restarted":               func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[0].UpFrom = 19 },
		"peer marked down in between":  func(r *heartbeatReceipt, _ *[]int) { r.Down.OSDs[0].DownAt = 19 },
		"unknown peer":                 func(_ *heartbeatReceipt, p *[]int) { *p = []int{0, 3} },
		"map older than down":          func(r *heartbeatReceipt, _ *[]int) { r.Down.Epoch = 18 },
		"no map after the cut":         func(r *heartbeatReceipt, _ *[]int) { r.Down = nil },
		"no cut start":                 func(r *heartbeatReceipt, _ *[]int) { r.CutStartedAt = time.Time{} },
		"down map read before the cut": func(r *heartbeatReceipt, _ *[]int) { r.DownSeenAt = r.CutStartedAt.Add(-time.Second) },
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
			for i := range r.ClusterLog {
				r.ClusterLog[i] = strings.Replace(r.ClusterLog[i], old, new, 1)
			}
		}
	}
	stamp := func(index int, clock string) func(*heartbeatReceipt) {
		return func(r *heartbeatReceipt) {
			_, rest, _ := strings.Cut(r.ClusterLog[index], " ")
			r.ClusterLog[index] = clock + " " + rest
		}
	}
	exits := map[string]func(*heartbeatReceipt){
		"still running":  func(r *heartbeatReceipt) { r.Exited = false },
		"no rebind line": func(r *heartbeatReceipt) { r.RebindLines = nil },
		"another rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{"2026-12-01T07:11:13.008+0000 x -1 rebind public_messenger failed"}
		},
		"unstamped rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{"osd.2 19 _committed_osd_maps marked down: rebind cluster_messenger failed"}
		},
		"old rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{strings.Replace(heartbeatRebindSample, "2026-12-01T07:11", "2026-12-01T06:11", 1)}
		},
		"rebind after the exit": func(r *heartbeatReceipt) { r.ExitSeenAt = r.DownSeenAt.Add(5 * time.Second) },
		"rebind of an older map": func(r *heartbeatReceipt) {
			r.RebindLines = []string{strings.Replace(heartbeatRebindSample, "osd.2 19", "osd.2 18", 1)}
		},
		"another OSD's rebind": func(r *heartbeatReceipt) {
			r.RebindLines = []string{strings.Replace(heartbeatRebindSample, "osd.2 19", "osd.12 19", 1)}
		},
		"one reporter":               replace("(2 reporters", "(1 reporters"),
		"another level":              replace("different host", "different rack"),
		"before the grace":           replace("after 29.000055", "after 19.5"),
		"shorter grace":              replace("grace 20.000000", "grace 10.000000"),
		"warning record":             replace("cluster [INF] osd.2 failed", "cluster [WRN] osd.2 failed"),
		"another OSD's failure":      replace("osd.2 failed", "osd.12 failed"),
		"old failure, current dead":  stamp(0, "2000-01-01T00:00:00.000000+0000"),
		"failure before the cut":     stamp(0, "2026-12-01T07:10:31.000000+0000"),
		"failure after the down map": stamp(0, "2026-12-01T07:11:03.200000+0000"),
		"unstamped failure":          func(r *heartbeatReceipt) { _, rest, _ := strings.Cut(r.ClusterLog[0], " "); r.ClusterLog[0] = rest },
		"malformed failure stamp":    stamp(0, "2026-12-01 07:11:02"),
		"not still running":          replace("but it is still running", "and it stopped"),
		"old still running":          stamp(2, "2026-11-30T07:11:03.314228+0000"),
		"unstamped still running":    func(r *heartbeatReceipt) { _, rest, _ := strings.Cut(r.ClusterLog[2], " "); r.ClusterLog[2] = rest },
		"dead before the down":       replace("as of e19", "as of e18"),
		"old dead record":            stamp(3, "2026-11-30T07:11:03.314536+0000"),
		"dead after the exit":        stamp(3, "2026-12-01T07:11:15.000000+0000"),
		"no dead record":             replace("marked itself dead", "marked itself out"),
		"unparsable grace value":     func(r *heartbeatReceipt) { r.Grace = "twenty" },
		"no exit read":               func(r *heartbeatReceipt) { r.ExitSeenAt = time.Time{} },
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
	// A failure record of an earlier event beside this cut's is another
	// event's and is left out: the cut's own record decides.
	r, _ = heartbeatSampleReceipt()
	r.Phase = "exit"
	old := strings.Replace(strings.Replace(heartbeatClusterLogSample[0], "2026-12-01T07:11:02", "2026-12-01T06:00:02", 1), "(2 reporters", "(1 reporters", 1)
	r.ClusterLog = append([]string{old}, r.ClusterLog...)
	if f, _, err := judgeHeartbeatExit(r, 19); err != nil || f.Reporters != 2 {
		t.Error("an earlier record outside the window decided the verdict:", f, err)
	}
	restores := map[string]func(*heartbeatReceipt){
		"not restored":           func(r *heartbeatReceipt) { r.Restored = false },
		"not started":            func(r *heartbeatReceipt) { r.Started = false },
		"still down":             func(r *heartbeatReceipt) { r.After.OSDs[2].Up = 0 },
		"another uuid":           func(r *heartbeatReceipt) { r.After.OSDs[2].UUID = "other" },
		"up from the down":       func(r *heartbeatReceipt) { r.After.OSDs[2].UpFrom = 19 },
		"up_from newer than map": func(r *heartbeatReceipt) { r.After.OSDs[2].UpFrom = 24 },
		"down again in between":  func(r *heartbeatReceipt) { r.After.OSDs[2].DownAt = 21 },
		"no map":                 func(r *heartbeatReceipt) { r.After = nil },
	}
	for name, change := range restores {
		r, _ := heartbeatSampleReceipt()
		r.Phase, r.Restored, r.Started = "restore", true, true
		change(&r)
		if _, err := judgeHeartbeatRestore(r, "uuid-2", 19, 19); err == nil {
			t.Error("restore accepted:", name)
		}
	}
	r, _ = heartbeatSampleReceipt()
	r.Phase, r.Restored, r.Started = "restore", true, true
	if _, err := judgeHeartbeatRestore(r, "uuid-2", 19, 22); err == nil {
		t.Error("restore accepted: up from the epoch it marked itself dead as of")
	}
	// The last record in the window wins when an OSD is marked down twice.
	w := heartbeatWindow{r.CutStartedAt, r.ExitSeenAt}
	twice := append(slices.Clone(heartbeatClusterLogSample),
		strings.Replace(strings.Replace(heartbeatClusterLogSample[0], "after 29.000055", "after 41.5", 1), "07:11:02.216817", "07:11:02.900000", 1),
		strings.Replace(strings.Replace(heartbeatClusterLogSample[3], "e19", "e21", 1), "07:11:03.314536", "07:11:04.000000", 1))
	if f, _, err := parseHeartbeatFailure(twice, 2, w); err != nil || f.After != 41.5 {
		t.Error("last failure record:", f, err)
	}
	if e, _, _, err := parseHeartbeatDead(twice, 2, w); err != nil || e != 21 {
		t.Error("last dead record:", e, err)
	}
}
