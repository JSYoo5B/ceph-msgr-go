package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Which native path brings an OSD that missed writes up to date: log-based
// recovery or backfill. The recipe is the fixture provider's
// TestOSDRecoveryAndBackfillReceipts (ceph-testcontainers-go v1.0.1,
// internal/integration/osd_recovery_receipt_integration_helpers_test.go),
// replayed on this repository's fixture with Go writes and reads. The pinned
// source (Ceph v20.2.4) gives the native behaviour:
//
//   - When a peer's last_update is not older than the authoritative log_tail,
//     the primary keeps it in the acting set and recovers the objects of the
//     log between them; when it is older, the primary takes it out of the
//     acting set as a backfill target that starts again from the beginning of
//     the PG (src/osd/PeeringState.cc calc_replicated_acting and
//     calc_ec_acting; last_backfill MIN, src/osd/PeeringState.cc
//     activate).
//   - norecover and nobackfill keep the primary from starting either
//     (src/osd/PrimaryLogPG.cc start_recovery_ops), so one `pg query` of the
//     primary while they are set shows the chosen path before any object
//     moves: state, up and acting sets, peer_info last_backfill and the
//     recovery_progress backfill_targets (src/osd/PrimaryLogPG.cc
//     dump_recovery_info).
//   - num_objects_recovered of the PG's stat_sum counts the objects the
//     primary recovered or backfilled (src/osd/PrimaryLogPG.cc
//     on_global_recover and on_peer_recover).

// recoveryEversion is Ceph's epoch'version position in a PG log.
type recoveryEversion struct{ Epoch, Version uint64 }

func parseRecoveryEversion(text string) (recoveryEversion, error) {
	epoch, version, found := strings.Cut(text, "'")
	if !found {
		return recoveryEversion{}, fmt.Errorf("eversion %q", text)
	}
	e, err := strconv.ParseUint(epoch, 10, 32)
	if err != nil {
		return recoveryEversion{}, fmt.Errorf("eversion %q: %w", text, err)
	}
	v, err := strconv.ParseUint(version, 10, 64)
	if err != nil {
		return recoveryEversion{}, fmt.Errorf("eversion %q: %w", text, err)
	}
	return recoveryEversion{e, v}, nil
}

func (a recoveryEversion) less(b recoveryEversion) bool {
	return a.Epoch < b.Epoch || a.Epoch == b.Epoch && a.Version < b.Version
}

func (a recoveryEversion) String() string { return fmt.Sprintf("%d'%d", a.Epoch, a.Version) }

// pgRecoveryPeer is one peer_info entry of the primary's query.
type pgRecoveryPeer struct {
	Peer         string `json:"peer"`
	LastUpdate   string `json:"last_update"`
	LastComplete string `json:"last_complete"`
	LastBackfill string `json:"last_backfill"`
}

// pgRecoveryQuery is the owned-pool oracle's projection of one `pg query`
// of a primary (tools/osd_pool_mode_pgrecovery_oracle.py). BackfillTargets
// is nil when the primary reported no recovery_progress at all and empty
// when it reported an empty array.
type pgRecoveryQuery struct {
	PGID   string  `json:"pgid"`
	OSD    int32   `json:"osd"`
	Type   int     `json:"pool_type"`
	State  string  `json:"state"`
	Epoch  uint32  `json:"epoch"`
	Up     []int32 `json:"up"`
	Acting []int32 `json:"acting"`
	Info   struct {
		PGID         string `json:"pgid"`
		LastUpdate   string `json:"last_update"`
		LastComplete string `json:"last_complete"`
		LogTail      string `json:"log_tail"`
	} `json:"info"`
	StatSum struct {
		Objects   int64 `json:"num_objects"`
		Recovered int64 `json:"num_objects_recovered"`
		Degraded  int64 `json:"num_objects_degraded"`
	} `json:"stat_sum"`
	Peers           []pgRecoveryPeer `json:"peers"`
	BackfillTargets []string         `json:"backfill_targets"`
}

// pgShardOSD returns the OSD of a PG shard as the query names it: "1" in a
// replicated pool, "1(2)" for shard 2 in an erasure-coded one; the shard,
// -1 for a replicated peer.
func pgShardOSD(name string) (osdID int32, shard int, err error) {
	id, rest, hasShard := strings.Cut(name, "(")
	n, err := strconv.ParseInt(id, 10, 32)
	if err != nil || n < 0 {
		return 0, 0, fmt.Errorf("PG shard %q has no OSD", name)
	}
	if !hasShard {
		return int32(n), -1, nil
	}
	s, ok := strings.CutSuffix(rest, ")")
	k, err := strconv.Atoi(s)
	if !ok || err != nil || k < 0 {
		return 0, 0, fmt.Errorf("PG shard %q has no shard", name)
	}
	return int32(n), k, nil
}

// recoveryPath tells, from one query of the primary while recovery is held,
// how the primary brings victim up to date. stoppedAt is the primary's
// last_update when victim stopped, the newest entry victim holds; shard is
// victim's acting position in an erasure-coded PG and -1 in a replicated
// one. Log recovery keeps victim up and acting, with no backfill target,
// last_backfill MAX, a log that still reaches back to stoppedAt, and the
// victim complete exactly to stoppedAt (its pre-loss last_update, so the
// peer state is the one it stopped with), behind the primary's
// last_update. Backfill keeps victim up
// but not acting, as the one backfill target, with last_backfill MIN and a
// log tail after stoppedAt. Anything else is an error.
func recoveryPath(q pgRecoveryQuery, victim int32, shard int, stoppedAt recoveryEversion) (string, error) {
	tail, err := parseRecoveryEversion(q.Info.LogTail)
	if err != nil {
		return "", err
	}
	last, err := parseRecoveryEversion(q.Info.LastUpdate)
	if err != nil {
		return "", err
	}
	if !stoppedAt.less(last) {
		return "", fmt.Errorf("the primary's last_update %s is not past %s: nothing to recover", last, stoppedAt)
	}
	isVictim := func(name string) bool {
		osdID, s, err := pgShardOSD(name)
		return err == nil && osdID == victim && s == shard
	}
	index := slices.IndexFunc(q.Peers, func(p pgRecoveryPeer) bool { return isVictim(p.Peer) })
	if index < 0 {
		return "", fmt.Errorf("osd.%d shard %d is not a peer: %+v", victim, shard, q.Peers)
	}
	peer := q.Peers[index]
	if q.BackfillTargets == nil {
		return "", fmt.Errorf("the primary reported no backfill targets in state %s", q.State)
	}
	at := func(set []int32) bool {
		if shard < 0 {
			return slices.Contains(set, victim)
		}
		return shard < len(set) && set[shard] == victim
	}
	states := strings.Split(q.State, "+")
	inState := func(names ...string) bool {
		return slices.ContainsFunc(names, func(n string) bool { return slices.Contains(states, n) })
	}
	inUp, inActing, targets := at(q.Up), at(q.Acting), q.BackfillTargets
	switch {
	case inUp && inActing && len(targets) == 0 && peer.LastBackfill == "MAX" && !stoppedAt.less(tail) && inState("recovering", "recovery_wait") && !inState("backfilling", "backfill_wait"):
		complete, err := parseRecoveryEversion(peer.LastComplete)
		if err != nil {
			return "", err
		}
		if complete != stoppedAt || !complete.less(last) {
			return "", fmt.Errorf("osd.%d is complete at %s, stopped at %s, the primary at %s", victim, complete, stoppedAt, last)
		}
		return "log", nil
	case inUp && !inActing && len(targets) == 1 && isVictim(targets[0]) && peer.LastBackfill == "MIN" && stoppedAt.less(tail) && inState("backfilling", "backfill_wait") && !inState("recovering", "recovery_wait"):
		return "backfill", nil
	}
	return "", fmt.Errorf("neither log recovery nor backfill of osd.%d shard %d: state %s, up %v, acting %v, backfill targets %v, peer %+v, log tail %s, stopped at %s",
		victim, shard, q.State, q.Up, q.Acting, targets, peer, tail, stoppedAt)
}

// recoveryPhaseReceipt is what a phase logs in OSD_RECOVERY_GO_RECEIPT.
type recoveryPhaseReceipt struct {
	Path            string   `json:"path"`
	Victim          string   `json:"victim"`
	GoWritten       int      `json:"go_written"`
	StoppedAt       string   `json:"stopped_at"`
	HeldState       string   `json:"held_state"`
	HeldEpoch       uint32   `json:"held_epoch"`
	HeldUp          []int32  `json:"held_up"`
	HeldActing      []int32  `json:"held_acting"`
	LogTail         string   `json:"log_tail"`
	PeerLastUpdate  string   `json:"peer_last_update"`
	PeerComplete    string   `json:"peer_last_complete"`
	PeerBackfill    string   `json:"peer_last_backfill"`
	BackfillTargets []string `json:"backfill_targets"`
	Recovered       int64    `json:"recovered"`
	CleanEpoch      uint32   `json:"clean_epoch"`
	CleanActing     []int32  `json:"clean_acting"`
}

// recoveryRun is one run of the scenario on its owned one-PG pool.
type recoveryRun struct {
	t       *testing.T
	ctx     context.Context
	c       *control.Client
	request func(osdFixtureOracle, ...osd.Operation) osd.Request
	erasure bool
	width   int
	pgid    string
	// contents is every object written so far, natively or by Go.
	contents map[string][]byte
	// stopped lists the OSDs the run stopped and has not started.
	stopped []int32
}

// recoveryContent is an object's deterministic content.
func recoveryContent(name string) []byte { return bytes.Repeat([]byte(name), 64) }

// query reads the recovery fields of the PG from the OSD that primary names.
func (r *recoveryRun) query(primary int32) pgRecoveryQuery {
	r.t.Helper()
	var got struct {
		Query pgRecoveryQuery `json:"pg_recovery"`
	}
	nativePoolResult(r.t, r.ctx, "pgrecovery", map[string]any{"pgid": r.pgid, "osd": primary}, &got)
	if got.Query.PGID != r.pgid || got.Query.OSD != primary {
		r.t.Fatalf("the pg query answered for %s on osd.%d, not for %s on osd.%d", got.Query.PGID, got.Query.OSD, r.pgid, primary)
	}
	return got.Query
}

// fromPrimary reports whether q carries the info of the OSD it was sent to
// as that PG's primary: the pgid itself in a replicated pool, the pgid with
// the shard of that OSD's acting position in an erasure-coded one. A reply
// of a replica, or of an OSD outside the acting set, is not the primary's
// view of the PG and decides nothing.
func (r *recoveryRun) fromPrimary(q pgRecoveryQuery) bool {
	if !r.erasure {
		return q.Info.PGID == r.pgid && len(q.Acting) > 0 && q.Acting[0] == q.OSD
	}
	// The run's erasure-coded pool is not optimized, so its primary is the
	// first acting member (src/osd/OSDMap.cc _pick_primary).
	position := slices.IndexFunc(q.Acting, func(osdID int32) bool { return osdID != crushItemNone })
	return position >= 0 && q.Acting[position] == q.OSD && q.Info.PGID == fmt.Sprintf("%ss%d", r.pgid, position)
}

// primaryQuery is query that requires the reply to be the primary's
// (fromPrimary).
func (r *recoveryRun) primaryQuery(primary int32) pgRecoveryQuery {
	r.t.Helper()
	q := r.query(primary)
	if !r.fromPrimary(q) {
		r.t.Fatalf("osd.%d did not answer as the primary of %s: info of %s, acting %v", primary, r.pgid, q.Info.PGID, q.Acting)
	}
	return q
}

// wait queries the primary until judge accepts a reply, within the run's
// bound, and returns it.
func (r *recoveryRun) wait(label string, primary int32, judge func(pgRecoveryQuery) bool) pgRecoveryQuery {
	r.t.Helper()
	var seen []string
	for attempt := 1; attempt <= 180; attempt++ {
		q := r.query(primary)
		if r.fromPrimary(q) && judge(q) {
			r.t.Logf("%s: epoch %d state %s up %v acting %v (observation %d, seen before %v)", label, q.Epoch, q.State, q.Up, q.Acting, attempt, seen)
			return q
		}
		step := fmt.Sprintf("e%d %s %v/%v", q.Epoch, q.State, q.Up, q.Acting)
		if len(seen) == 0 || seen[len(seen)-1] != step {
			seen = append(seen, step)
		}
		select {
		case <-r.ctx.Done():
			r.t.Fatalf("%s was not observed: %v (seen %v)", label, r.ctx.Err(), seen)
		case <-time.After(time.Second):
		}
	}
	r.t.Fatalf("%s was not observed (seen %v)", label, seen)
	return pgRecoveryQuery{}
}

// waitReplaced waits, within the run's bound, until the member the native
// map now makes primary reports, as primary and at a map epoch after since,
// the PG active without old and with victim acting at its position, and
// returns that query.
func (r *recoveryRun) waitReplaced(old, victim int32, shard int, since uint32) pgRecoveryQuery {
	r.t.Helper()
	var seen []string
	for attempt := 1; attempt <= 180; attempt++ {
		route := poolPlace(r.t, r.ctx, 1, "seed-0", "")
		if route.PrimaryID != old && route.PrimaryID >= 0 {
			q := r.query(route.PrimaryID)
			if r.fromPrimary(q) && q.Epoch > since && strings.HasPrefix(q.State, "active") && !slices.Contains(q.Acting, old) &&
				(shard < 0 && slices.Contains(q.Acting, victim) || shard >= 0 && shard < len(q.Acting) && q.Acting[shard] == victim) {
				r.t.Logf("active without osd.%d: primary osd.%d epoch %d state %s up %v acting %v (observation %d, seen before %v)", old, route.PrimaryID, q.Epoch, q.State, q.Up, q.Acting, attempt, seen)
				return q
			}
			seen = append(seen, fmt.Sprintf("osd.%d e%d %s %v", route.PrimaryID, q.Epoch, q.State, q.Acting))
		}
		select {
		case <-r.ctx.Done():
			r.t.Fatalf("the PG was not active without osd.%d: %v (seen %v)", old, r.ctx.Err(), seen)
		case <-time.After(time.Second):
		}
	}
	r.t.Fatalf("the PG was not active without osd.%d (seen %v)", old, seen)
	return pgRecoveryQuery{}
}

// clean reports whether q shows the PG active+clean on width OSDs.
func (r *recoveryRun) clean(q pgRecoveryQuery) bool {
	return q.State == "active+clean" && len(q.Acting) == r.width && !slices.Contains(q.Acting, crushItemNone) && slices.Equal(q.Up, q.Acting)
}

// daemon stops or starts one owned OSD through the fixture.
func (r *recoveryRun) daemon(action string, id int32) {
	r.t.Helper()
	if action == "stop" {
		// Recorded before the request: a failed control cannot prove that
		// the daemon still runs, and the run's restore starts it.
		r.stopped = append(r.stopped, id)
	}
	if err := fixtureControl(r.ctx, action, "osd", strconv.Itoa(int(id))); err != nil {
		r.t.Fatal(action, " osd.", id, ": ", err)
	}
	if action == "start" {
		r.stopped = slices.DeleteFunc(r.stopped, func(o int32) bool { return o == id })
	}
}

// restore starts every OSD the run stopped and did not start, and waits
// once for every OSD up and every PG clean.
func (r *recoveryRun) restore() {
	if len(r.stopped) == 0 {
		return
	}
	ctx, stop := context.WithTimeout(context.Background(), 300*time.Second)
	defer stop()
	down := slices.Clone(r.stopped)
	for _, err := range restoreOSDOutages(down,
		func(id int32) error { return fixtureControl(ctx, "start", "osd", strconv.Itoa(int(id))) },
		func() error { return fixtureControl(ctx, "verify", "osd-ready", "clean") }) {
		r.t.Error(err)
	}
	r.t.Logf("restored: started osd %v", down)
}

// write writes one object through Go to the primary of the object's current
// placement and requires an accepted ONDISK reply.
func (r *recoveryRun) write(name string) {
	r.t.Helper()
	data := recoveryContent(name)
	route := poolPlace(r.t, r.ctx, 1, name, "")
	o := mutationConnection(r.t, r.c, r.ctx, route)
	defer cleanuptest.Close(o)
	req := r.request(route, osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: data})
	req.ModificationTime = osd.Time{Seconds: 1700030400}
	reply, err := o.Request(r.ctx, req)
	if err != nil || reply.Code != 0 || reply.Flags&cephosd.FlagOnDisk == 0 || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 {
		r.t.Fatalf("Go write of %s through osd.%d: err=%v code=%d flags=%#x; not resent", name, route.ID, err, reply.Code, reply.Flags)
	}
	r.contents[name] = data
}

// readAll reads every object through Go from the primary of its current
// placement and natively with a client of its own, and requires the
// written bytes from both.
func (r *recoveryRun) readAll(label string) {
	r.t.Helper()
	for _, name := range slices.Sorted(maps.Keys(r.contents)) {
		want := r.contents[name]
		route := poolPlace(r.t, r.ctx, 1, name, "")
		o := mutationConnection(r.t, r.c, r.ctx, route)
		reply, err := o.Request(r.ctx, r.request(route, osd.Operation{Code: osd.Read, Length: uint64(len(want)) + 64}))
		_ = o.Close()
		if err != nil || reply.Code != 0 || len(reply.Operations) != 1 || !bytes.Equal(reply.Operations[0].Data, want) {
			r.t.Fatalf("%s: Go read of %s through osd.%d: err=%v code=%d", label, name, route.ID, err, reply.Code)
		}
		if native := poolObserve(r.t, r.ctx, 1, name, "", ""); native.Code != 0 || !bytes.Equal(native.Data, want) {
			r.t.Fatalf("%s: native read of %s: code %d, %d bytes", label, name, native.Code, len(native.Data))
		}
	}
	r.t.Logf("%s: %d objects read through Go and natively", label, len(r.contents))
}

// lowerLogBounds sets the PG-log bounds of the duplicate-history control
// (owned-pool oracle mode pglogbounds) and restores them in a cleanup.
func (r *recoveryRun) lowerLogBounds() {
	r.t.Helper()
	r.t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		var got pgLogBoundsReceipt
		nativePoolResult(r.t, ctx, "pglogbounds", map[string]any{"action": "restore"}, &got)
		if got.Bounds.Claimed || !got.Bounds.Restored {
			r.t.Errorf("PG-log bounds were not restored: %q", got.Bounds.Failures)
		}
	})
	var set pgLogBoundsReceipt
	nativePoolResult(r.t, r.ctx, "pglogbounds", map[string]any{"action": "lower"}, &set)
	if !set.Bounds.Lowered || len(set.Bounds.Failures) != 0 || len(set.Bounds.Effective) < r.width {
		r.t.Fatalf("PG-log bounds were not lowered: %q", set.Bounds.Failures)
	}
	for osdName, values := range set.Bounds.Effective {
		if !maps.Equal(values, dupHistoryBounds) {
			r.t.Fatalf("osd.%s applies %v; want %v", osdName, values, dupHistoryBounds)
		}
	}
}

// recoveryBackfillScenario replays the provider recipe on an owned one-PG
// pool: replicated with size 2 and min_size 1, or erasure-coded k=2,m=1
// (non-optimized, the cluster's default plugin) on the three BlueStore OSDs.
// Eight objects are seeded natively. The victim is a non-primary acting
// OSD; in the erasure-coded pool it is the OSD of one shard, identified as
// osd(shard) throughout. Two phases follow, each with the victim stopped
// in order, objects written through Go while it is away, norecover and
// nobackfill held, the victim started again and one query of the primary
// deciding the path (recoveryPath):
//
//   - log: three Go writes with the cluster's PG-log bounds;
//   - backfill: the PG log bounded to four entries (mode pglogbounds), then
//     twelve Go writes, which trim the log past the victim's last entry.
//
// While the flags hold, num_objects_recovered stays unchanged for five
// seconds; after they are released the PG is clean with the victim acting
// again, num_objects_recovered grew by exactly the objects written while it
// was away, and every object reads back through Go and natively. At the end
// the primary stops and every object is read through Go and natively from
// the remaining OSDs: the recovered replica alone, or the recovered shard
// with the third one, which cannot decode an object without it. Everything
// the run changed is restored.
//
// Not established: recovery while writes continue, async recovery, a
// victim that is the primary, other widths or plugins, and which objects a
// push or a backfill scan carried.
func recoveryBackfillScenario(t *testing.T, erasure bool) {
	if os.Getenv("CEPH_MSGR_TEST_OSD_REPLICAS") != "3" || os.Getenv("CEPH_MSGR_TEST_OSD_STORE") != "bluestore" {
		t.Skip("requires the three-BlueStore-OSD fixture")
	}
	fixture, request, hash := osdFixture, osdObjectRequest, false
	if isReplicatedPGFixtureProfile() {
		fixture, request, hash = replicatedPGFixture, replicatedPGRequest, true
	}
	c, _, _, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Second)
	defer cancel()
	if !osdPathAdmitted(t, ctx, "osd-recovery-paths") {
		t.Skip("requires capability osd-recovery-paths")
	}
	r := &recoveryRun{t: t, ctx: ctx, c: c, request: request, erasure: erasure, width: 2, contents: map[string][]byte{}}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		removed := nativePool(t, cleanup, "cleanup", nil)
		if !removed.PoolsRemoved {
			t.Error("owned pool was not removed")
		}
		if slices.Contains(removed.ECProfilesRemaining, erasureK2M1.profile) {
			t.Error("owned erasure-code profile was not removed")
		}
	})
	// Registered after the pool removal, so it runs before it; every hold
	// below registers its own release later, which runs before this.
	t.Cleanup(r.restore)
	kind := "replicated size 2"
	var created poolReceipt
	if erasure {
		kind, r.width = "erasure k=2 m=1", 3
		created = nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 1, "hashpspool": hash, "erasure": true, "width": erasureK2M1.name})
	} else {
		created = nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 1, "hashpspool": hash, "size": 2, "min_size": 1})
	}
	if created.PGNum != 1 || (created.PoolType == 3) != erasure || created.Size != r.width {
		t.Fatalf("owned pool is not %s with one PG: type %d size %d pg_num %d", kind, created.PoolType, created.Size, created.PGNum)
	}
	for i := range 8 {
		name := fmt.Sprintf("seed-%d", i)
		data := recoveryContent(name)
		poolSeed(t, ctx, 1, name, "", data, nil)
		r.contents[name] = data
	}
	origin := poolPlace(t, ctx, 1, "seed-0", "")
	r.pgid = origin.PGID
	primary := origin.PrimaryID
	healthy := r.wait("clean on every OSD", primary, r.clean)
	// The victim is the last acting member that is not the primary; in the
	// erasure-coded pool its position is its shard.
	shard, victim := -1, int32(-1)
	for i, osdID := range healthy.Acting {
		if osdID != primary {
			victim = osdID
			if erasure {
				shard = i
			}
		}
	}
	if victim < 0 || len(healthy.Acting) != r.width {
		t.Fatalf("no acting member besides primary osd.%d: %v", primary, healthy.Acting)
	}
	victimName := strconv.Itoa(int(victim))
	if erasure {
		victimName = fmt.Sprintf("%d(%d)", victim, shard)
	}
	t.Logf("%s pool %d PG %s: primary osd.%d, acting %v, victim %s", kind, created.PoolID, r.pgid, primary, healthy.Acting, victimName)
	r.readAll("after the native seed")

	var phases []recoveryPhaseReceipt
	// Each observation below must come from a map newer than the one before
	// it, so that a record of an earlier phase or interval never decides a
	// later step.
	last := healthy.Epoch
	for _, phase := range []struct {
		path     string
		writes   int
		shortLog bool
	}{{"log", 3, false}, {"backfill", 12, true}} {
		if phase.shortLog {
			r.lowerLogBounds()
		}
		before := r.primaryQuery(primary)
		stoppedAt, err := parseRecoveryEversion(before.Info.LastUpdate)
		if err != nil || !r.clean(before) || before.Epoch < last {
			t.Fatalf("before the %s phase: %v, state %s at epoch %d (previous step at %d)", phase.path, err, before.State, before.Epoch, last)
		}
		r.daemon("stop", victim)
		away := r.wait("degraded without "+victimName, primary, func(q pgRecoveryQuery) bool {
			return q.Epoch > before.Epoch && strings.Contains(q.State, "degraded") && strings.HasPrefix(q.State, "active") && !slices.Contains(q.Acting, victim)
		})
		for i := range phase.writes {
			r.write(fmt.Sprintf("%s-%d", phase.path, i))
		}
		flags := newRecoveryFlagHold(t)
		flags.hold(ctx)
		r.daemon("start", victim)
		held := r.wait("held in "+phase.path, primary, func(q pgRecoveryQuery) bool {
			return q.Epoch > away.Epoch && slices.Contains(q.Up, victim) && (strings.Contains(q.State, "recover") || strings.Contains(q.State, "backfill"))
		})
		path, err := recoveryPath(held, victim, shard, stoppedAt)
		raw, _ := json.Marshal(held)
		if err != nil || path != phase.path {
			t.Fatalf("held %s: path %q: %v\n%s", phase.path, path, err, raw)
		}
		t.Logf("OSD_RECOVERY_GO_RAW %s %s", phase.path, raw)
		time.Sleep(5 * time.Second)
		still := r.primaryQuery(primary)
		if still.StatSum.Recovered != held.StatSum.Recovered || !slices.Contains(still.Up, victim) || still.Epoch < held.Epoch {
			t.Fatalf("norecover and nobackfill set, but num_objects_recovered went from %d to %d (state %s, epoch %d after %d)", held.StatSum.Recovered, still.StatSum.Recovered, still.State, still.Epoch, held.Epoch)
		}
		flags.release(ctx)
		after := r.wait("clean with "+victimName+" acting", primary, func(q pgRecoveryQuery) bool {
			return q.Epoch > held.Epoch && r.clean(q) && (shard < 0 && slices.Contains(q.Acting, victim) || shard >= 0 && q.Acting[shard] == victim)
		})
		last = after.Epoch
		recovered := after.StatSum.Recovered - held.StatSum.Recovered
		if recovered != int64(phase.writes) {
			t.Fatalf("%s recovered %d objects; want the %d written through Go while %s was away", phase.path, recovered, phase.writes, victimName)
		}
		r.readAll("after the " + phase.path)
		receipt := recoveryPhaseReceipt{Path: path, Victim: victimName, GoWritten: phase.writes, StoppedAt: stoppedAt.String(), HeldState: held.State, HeldEpoch: held.Epoch,
			HeldUp: held.Up, HeldActing: held.Acting, LogTail: held.Info.LogTail, BackfillTargets: held.BackfillTargets, Recovered: recovered, CleanEpoch: after.Epoch, CleanActing: after.Acting}
		for _, peer := range held.Peers {
			if osdID, s, err := pgShardOSD(peer.Peer); err == nil && osdID == victim && s == shard {
				receipt.PeerLastUpdate, receipt.PeerComplete, receipt.PeerBackfill = peer.LastUpdate, peer.LastComplete, peer.LastBackfill
			}
		}
		phases = append(phases, receipt)
	}

	// The victim now holds every object: with the primary stopped, the PG
	// serves them without it.
	r.daemon("stop", primary)
	replaced := r.waitReplaced(primary, victim, shard, last)
	r.readAll("without the primary")
	r.daemon("start", primary)
	// A pg query sent to an OSD that the map still has down fails, so the
	// fixture's own check of every OSD up and every PG clean comes first.
	if err := fixtureControl(ctx, "verify", "osd-ready", "clean"); err != nil {
		t.Fatal("every OSD up and every PG clean after the primary's restart:", err)
	}
	final := poolPlace(t, ctx, 1, "seed-0", "")
	r.wait("clean on every OSD again", final.PrimaryID, func(q pgRecoveryQuery) bool { return q.Epoch > replaced.Epoch && r.clean(q) })
	receipt, err := json.Marshal(map[string]any{"pool": kind, "pg": r.pgid, "primary": primary, "victim": victimName, "acting": healthy.Acting, "phases": phases})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("OSD_RECOVERY_GO_RECEIPT %s", receipt)
	if len(r.stopped) != 0 {
		t.Fatal(errors.New("OSDs still stopped at the end"), r.stopped)
	}
}

// TestCephOSDReplicatedRecoveryBackfillIntegration is recoveryBackfillScenario
// on a replicated size-2 pool.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdreplicatedrecoverybackfill key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-recovery-paths
//scenario:row osd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdreplicatedrecoverybackfill key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-recovery-paths
//scenario:covers CLIENT to OSD
//scenario:covers Daemon-to-daemon
//fixture:isolated stops two OSDs, sets norecover/nobackfill and the PG-log bounds (restored)
func TestCephOSDReplicatedRecoveryBackfillIntegration(t *testing.T) {
	recoveryBackfillScenario(t, false)
}

// TestCephOSDErasureRecoveryBackfillIntegration is recoveryBackfillScenario on
// an erasure-coded k=2,m=1 pool.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osderasurerecoverybackfill key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-recovery-paths
//scenario:row osd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osderasurerecoverybackfill key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 capabilities=osd-recovery-paths
//scenario:covers CLIENT to OSD
//scenario:covers Daemon-to-daemon
//fixture:isolated stops two OSDs, sets norecover/nobackfill and the PG-log bounds (restored)
func TestCephOSDErasureRecoveryBackfillIntegration(t *testing.T) {
	recoveryBackfillScenario(t, true)
}

// Held queries in the projection of mode pgrecovery, with the values of the
// provider recipe's native samples on quay.io/ceph/ceph:v20.2.4
// (ceph-testcontainers-go v1.0.1,
// internal/integration/osd_recovery_receipt_fixture_test.go): a replicated
// size-2 pool whose osd.0 stopped at 16'20 (log) and 19'25 (backfill), and a
// k=2,m=1 pool whose shard 1 on osd.2 stopped at 20'20 and 23'25.
const (
	recoveryLogSample             = `{"pgid":"2.0","osd":1,"pool_type":1,"state":"active+recovering+degraded","epoch":19,"up":[1,0],"acting":[1,0],"info":{"last_update":"19'25","last_complete":"19'25","log_tail":"0'0"},"stat_sum":{"num_objects":25,"num_objects_recovered":0,"num_objects_degraded":5},"peers":[{"peer":"0","last_update":"19'25","last_complete":"16'20","last_backfill":"MAX"}],"backfill_targets":[]}`
	recoveryBackfillSample        = `{"pgid":"2.0","osd":1,"pool_type":1,"state":"active+undersized+degraded+remapped+backfilling","epoch":26,"up":[1,0],"acting":[1],"info":{"last_update":"26'85","last_complete":"26'85","log_tail":"26'74"},"stat_sum":{"num_objects":85,"num_objects_recovered":5,"num_objects_degraded":85},"peers":[{"peer":"0","last_update":"26'85","last_complete":"26'85","last_backfill":"MIN"}],"backfill_targets":["0"]}`
	recoveryErasureLogSample      = `{"pgid":"2.0","osd":1,"pool_type":3,"state":"active+recovering+degraded","epoch":23,"up":[1,2,0],"acting":[1,2,0],"info":{"last_update":"23'25","last_complete":"23'25","log_tail":"0'0"},"stat_sum":{"num_objects":25,"num_objects_recovered":0,"num_objects_degraded":5},"peers":[{"peer":"0(2)","last_update":"23'25","last_complete":"23'25","last_backfill":"MAX"},{"peer":"2(1)","last_update":"23'25","last_complete":"20'20","last_backfill":"MAX"}],"backfill_targets":[]}`
	recoveryErasureBackfillSample = `{"pgid":"2.0","osd":1,"pool_type":3,"state":"active+undersized+degraded+remapped+backfilling","epoch":30,"up":[1,2,0],"acting":[1,2147483647,0],"info":{"last_update":"30'85","last_complete":"30'85","log_tail":"30'74"},"stat_sum":{"num_objects":85,"num_objects_recovered":5,"num_objects_degraded":85},"peers":[{"peer":"0(2)","last_update":"30'85","last_complete":"30'85","last_backfill":"MAX"},{"peer":"2(1)","last_update":"30'85","last_complete":"30'85","last_backfill":"MIN"}],"backfill_targets":["2(1)"]}`
)

func TestRecoveryPathClassifiesHeldQueries(t *testing.T) {
	parse := func(sample string) pgRecoveryQuery {
		t.Helper()
		var q pgRecoveryQuery
		if err := json.Unmarshal([]byte(sample), &q); err != nil {
			t.Fatal(err)
		}
		return q
	}
	type sampleCase struct {
		sample  string
		victim  int32
		shard   int
		stopped recoveryEversion
		want    string
	}
	cases := map[string]sampleCase{
		"log":              {recoveryLogSample, 0, -1, recoveryEversion{16, 20}, "log"},
		"backfill":         {recoveryBackfillSample, 0, -1, recoveryEversion{19, 25}, "backfill"},
		"erasure log":      {recoveryErasureLogSample, 2, 1, recoveryEversion{20, 20}, "log"},
		"erasure backfill": {recoveryErasureBackfillSample, 2, 1, recoveryEversion{23, 25}, "backfill"},
	}
	for name, c := range cases {
		if path, err := recoveryPath(parse(c.sample), c.victim, c.shard, c.stopped); err != nil || path != c.want {
			t.Errorf("%s: path %q, %v", name, path, err)
		}
	}
	// Each change breaks one condition of the native report.
	for name, change := range map[string]struct {
		sample, old, new string
	}{
		"log victim left the acting set":      {recoveryLogSample, `"acting":[1,0]`, `"acting":[1]`},
		"log victim left the up set":          {recoveryLogSample, `"up":[1,0]`, `"up":[1]`},
		"log with a backfill target":          {recoveryLogSample, `"backfill_targets":[]`, `"backfill_targets":["0"]`},
		"log without recovery progress":       {recoveryLogSample, `,"backfill_targets":[]`, ``},
		"log peer backfills":                  {recoveryLogSample, `"last_backfill":"MAX"`, `"last_backfill":"MIN"`},
		"log no longer covers the victim":     {recoveryLogSample, `"log_tail":"0'0"`, `"log_tail":"17'21"`},
		"log victim already complete":         {recoveryLogSample, `"last_complete":"16'20"`, `"last_complete":"19'25"`},
		"log victim complete past its stop":   {recoveryLogSample, `"last_complete":"16'20"`, `"last_complete":"17'21"`},
		"log victim complete before its stop": {recoveryLogSample, `"last_complete":"16'20"`, `"last_complete":"15'19"`},
		"log clean state":                     {recoveryLogSample, `active+recovering+degraded`, `active+clean`},
		"log also backfilling":                {recoveryLogSample, `active+recovering+degraded`, `active+recovering+backfilling+degraded`},
		"log victim not a peer":               {recoveryLogSample, `"peer":"0"`, `"peer":"3"`},
		"log nothing written":                 {recoveryLogSample, `"info":{"last_update":"19'25"`, `"info":{"last_update":"16'20"`},
		"backfill victim acting":              {recoveryBackfillSample, `"acting":[1]`, `"acting":[1,0]`},
		"backfill victim not up":              {recoveryBackfillSample, `"up":[1,0]`, `"up":[1]`},
		"backfill another target":             {recoveryBackfillSample, `"backfill_targets":["0"]`, `"backfill_targets":["3"]`},
		"backfill two targets":                {recoveryBackfillSample, `"backfill_targets":["0"]`, `"backfill_targets":["0","3"]`},
		"backfill no target":                  {recoveryBackfillSample, `"backfill_targets":["0"]`, `"backfill_targets":[]`},
		"backfill peer complete":              {recoveryBackfillSample, `"last_backfill":"MIN"`, `"last_backfill":"MAX"`},
		"backfill log still covers":           {recoveryBackfillSample, `"log_tail":"26'74"`, `"log_tail":"19'25"`},
		"backfill recovering state":           {recoveryBackfillSample, `backfilling`, `recovering`},
		"erasure log another shard":           {recoveryErasureLogSample, `"peer":"2(1)"`, `"peer":"2(0)"`},
		"erasure log shard moved":             {recoveryErasureLogSample, `"acting":[1,2,0]`, `"acting":[2,1,0]`},
		"erasure backfill other target":       {recoveryErasureBackfillSample, `"backfill_targets":["2(1)"]`, `"backfill_targets":["0(2)"]`},
		"erasure backfill target as shard":    {recoveryErasureBackfillSample, `"backfill_targets":["2(1)"]`, `"backfill_targets":["2(2)"]`},
		"erasure backfill shard acting":       {recoveryErasureBackfillSample, `"acting":[1,2147483647,0]`, `"acting":[1,2,0]`},
		"erasure backfill moved up":           {recoveryErasureBackfillSample, `"up":[1,2,0]`, `"up":[2,1,0]`},
	} {
		edited := strings.Replace(change.sample, change.old, change.new, 1)
		if edited == change.sample {
			t.Fatalf("%s: the change does not apply", name)
		}
		var c sampleCase
		for _, s := range cases {
			if s.sample == change.sample {
				c = s
			}
		}
		if path, err := recoveryPath(parse(edited), c.victim, c.shard, c.stopped); err == nil {
			t.Errorf("%s classified as %q", name, path)
		}
	}
	// osd.0 holds shard 2 of the erasure-coded PG, not the shard that missed
	// the writes.
	if path, err := recoveryPath(parse(recoveryErasureBackfillSample), 0, 2, recoveryEversion{23, 25}); err == nil {
		t.Errorf("osd.0 of shard 2 classified as %q", path)
	}
	for name, want := range map[string][2]int{"0": {0, -1}, "2(1)": {2, 1}, "12(0)": {12, 0}} {
		if osdID, shard, err := pgShardOSD(name); err != nil || int(osdID) != want[0] || shard != want[1] {
			t.Errorf("pgShardOSD(%q) = %d, %d, %v", name, osdID, shard, err)
		}
	}
	for _, name := range []string{"(1)", "1(", "1(x)", "-1", "osd.1"} {
		if _, _, err := pgShardOSD(name); err == nil {
			t.Errorf("pgShardOSD accepted %q", name)
		}
	}
	for _, text := range []string{"19", "a'1", "1'b", "4294967296'1"} {
		if _, err := parseRecoveryEversion(text); err == nil {
			t.Errorf("eversion %q accepted", text)
		}
	}
}

// Only the primary's own reply decides: the info of the pgid itself on the
// first acting member of a replicated PG, or of the first acting shard of a
// non-optimized erasure-coded one.
func TestRecoveryRunTakesOnlyThePrimarysReply(t *testing.T) {
	parse := func(sample string) pgRecoveryQuery {
		var q pgRecoveryQuery
		if err := json.Unmarshal([]byte(sample), &q); err != nil {
			t.Fatal(err)
		}
		return q
	}
	replicated, erasure := &recoveryRun{pgid: "2.0"}, &recoveryRun{pgid: "2.0", erasure: true}
	withInfo := func(sample, pgid string) string {
		return strings.Replace(sample, `"info":{`, `"info":{"pgid":"`+pgid+`",`, 1)
	}
	for name, c := range map[string]struct {
		run    *recoveryRun
		sample string
		want   bool
	}{
		"replicated primary":           {replicated, withInfo(recoveryLogSample, "2.0"), true},
		"replicated replica":           {replicated, strings.Replace(withInfo(recoveryLogSample, "2.0"), `"osd":1`, `"osd":0`, 1), false},
		"replicated another pg":        {replicated, withInfo(recoveryLogSample, "2.1"), false},
		"replicated without info pgid": {replicated, recoveryLogSample, false},
		"erasure primary shard":        {erasure, withInfo(recoveryErasureLogSample, "2.0s0"), true},
		"erasure another shard's info": {erasure, withInfo(recoveryErasureLogSample, "2.0s1"), false},
		"erasure replica":              {erasure, strings.Replace(withInfo(recoveryErasureLogSample, "2.0s1"), `"osd":1`, `"osd":2`, 1), false},
		"erasure after the primary":    {erasure, strings.Replace(strings.Replace(withInfo(recoveryErasureLogSample, "2.0s1"), `"osd":1`, `"osd":2`, 1), `"acting":[1,2,0]`, `"acting":[2147483647,2,0]`, 1), true},
		"erasure outside the acting":   {erasure, strings.Replace(withInfo(recoveryErasureLogSample, "2.0s0"), `"osd":1`, `"osd":5`, 1), false},
	} {
		if got := c.run.fromPrimary(parse(c.sample)); got != c.want {
			t.Errorf("%s: fromPrimary %t, want %t", name, got, c.want)
		}
	}
}
