package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// opsInFlightOp is one in-flight client op of the observed entity
// (tools/osd_ops_in_flight_oracle.py client_ops).
type opsInFlightOp struct {
	Index       int      `json:"index"`
	Reqid       string   `json:"reqid"`
	TID         uint64   `json:"tid"`
	PGID        string   `json:"pgid"`
	Epoch       uint32   `json:"epoch"`
	FlagPoint   string   `json:"flag_point"`
	Events      []string `json:"events"`
	Description string   `json:"description"`
}

// opsInFlightSnapshot is the fail-closed receipt of one bracketed snapshot of
// the primary's op tracker. Complete is false on a refused, oversized or
// unparsable reply and whenever the placement brackets differ.
type opsInFlightSnapshot struct {
	Complete           bool             `json:"complete"`
	Failures           []string         `json:"failures"`
	Code               int              `json:"code"`
	Bytes              int              `json:"bytes"`
	LimitBytes         int              `json:"limit_bytes"`
	SHA256             string           `json:"sha256"`
	Raw                string           `json:"raw"`
	Before             osdFixtureOracle `json:"before"`
	After              osdFixtureOracle `json:"after"`
	OSD                int32            `json:"osd"`
	PGID               string           `json:"pgid"`
	NumOps             int              `json:"num_ops"`
	Client             string           `json:"client"`
	AbsenceEstablished bool             `json:"absence_established"`
	Ops                []opsInFlightOp  `json:"ops"`
}

// dialSnapshot copies the client's dial counts per endpoint.
func (f *erasureFaultClient) dialSnapshot() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.dials)
}

// dialChange is one endpoint whose dial count changed since a snapshot.
type dialChange struct {
	endpoint    string
	before, now int
}

func (c dialChange) String() string {
	return fmt.Sprintf("%s (%d -> %d)", c.endpoint, c.before, c.now)
}

// newDials reports every endpoint the client dialed since snapshot, except
// the endpoints it had dialed before (its MON sessions may reconnect), and
// any further dial of the OSD endpoint, with the counts before and now.
func newDials(snapshot, now map[string]int, osdName string) []dialChange {
	var found []dialChange
	for endpoint, n := range now {
		if before, ok := snapshot[endpoint]; !ok || endpoint == osdName && n != before {
			found = append(found, dialChange{endpoint: endpoint, before: before, now: n})
		}
	}
	slices.SortFunc(found, func(a, b dialChange) int { return strings.Compare(a.endpoint, b.endpoint) })
	return found
}

// checkOneDial requires the dials since snapshot to be exactly one attempt at
// endpoint at, and no attempt at any other OSD endpoint: the OSD endpoint osd
// or one the client had not dialed before. A MON redial is allowed.
func checkOneDial(snapshot, now map[string]int, osdName, at string) error {
	found := newDials(snapshot, now, osdName)
	if len(found) != 1 || found[0].endpoint != at || found[0].now-found[0].before != 1 {
		return fmt.Errorf("dials since the snapshot %v; want exactly one new attempt at %s (%d before) and none at another OSD", found, at, snapshot[at])
	}
	return nil
}

// endWithin waits up to wait for the call's result. If none arrives it
// cancels the call and waits at most grace for a late result, which it
// reports only as a diagnostic, so a worker that stays blocked after the
// cancellation cannot hold the caller. ok is false whenever no result arrived
// within wait.
func endWithin[R any](finished <-chan R, wait, grace time.Duration, cancel func()) (result R, ok bool, late string) {
	select {
	case result = <-finished:
		return result, true, ""
	case <-time.After(wait):
	}
	cancel()
	select {
	case r := <-finished:
		return result, false, fmt.Sprintf("after the cancellation it ended with %+v", r)
	case <-time.After(grace):
		return result, false, fmt.Sprintf("it did not end within %v of the cancellation either", grace)
	}
}

// heldEvent is the event the pinned PrimaryLogPG::do_request marks when an op
// names a map epoch newer than the PG's (src/osd/PrimaryLogPG.cc:1855-1861).
const heldEvent = "op must wait for map"

// heldRequestEpochLead is how far beyond the placement's epoch the held
// request's map epoch lies: far more epochs than the test publishes.
const heldRequestEpochLead = 1000

// primaryOpsInFlight takes one bracketed snapshot of the primary's in-flight
// ops of one client entity and incarnation and rechecks its raw bytes.
func primaryOpsInFlight(t *testing.T, ctx context.Context, slot int, object string, gid uint64, incarnation int32) opsInFlightSnapshot {
	t.Helper()
	s := nativePool(t, ctx, "opsinflight", map[string]any{"slot": slot, "object": object,
		"entity": map[string]any{"type": "client", "num": gid, "inc": incarnation}}).OpsInFlight
	raw, err := base64.StdEncoding.DecodeString(s.Raw)
	digest := sha256.Sum256(raw)
	if s.Complete && (err != nil || len(raw) != s.Bytes || s.Bytes > s.LimitBytes || hex.EncodeToString(digest[:]) != s.SHA256) {
		t.Fatal("in-flight snapshot raw bytes differ from their receipt", err, len(raw), s.Bytes, s.LimitBytes)
	}
	if s.Complete {
		prefix := fmt.Sprintf(`"description":"osd_op(client.%d.%d:`, gid, incarnation)
		if n := bytes.Count(raw, []byte(prefix)); n != len(s.Ops) {
			t.Fatalf("parser found %d ops of client.%d.%d; the raw reply holds %d", len(s.Ops), gid, incarnation, n)
		}
	}
	return s
}

// checkHeldRequest judges one snapshot of the primary's op tracker,
// independently of the oracle's parse: a complete receipt between identical
// placement records that equal the route but for an epoch not older than
// the route's and older than the held one, answered by the route's primary, holding exactly one op of the client entity and
// incarnation, for the route's PG and shard at the held epoch, with its
// operations not yet decoded, delayed at the hold event, which follows the
// op's arrival at the PG without any event of execution in between or after.
// It returns that op.
func checkHeldRequest(s opsInFlightSnapshot, route osdFixtureOracle, gid uint64, incarnation int32, epoch uint32) (opsInFlightOp, error) {
	if !s.Complete || len(s.Failures) != 0 || s.Code != 0 || s.AbsenceEstablished {
		return opsInFlightOp{}, fmt.Errorf("incomplete in-flight snapshot: code %d, %q", s.Code, s.Failures)
	}
	if !samePlacement(s.Before, s.After) || s.Before.Epoch != s.After.Epoch || s.Before.Address != s.After.Address {
		return opsInFlightOp{}, fmt.Errorf("the placement records around the dump differ: %+v vs %+v", s.Before, s.After)
	}
	if !samePlacement(s.Before, route) || s.OSD != route.PrimaryID || s.PGID != route.PGID {
		return opsInFlightOp{}, fmt.Errorf("the dump of osd.%d for %s at %+v is not the route's primary: %+v", s.OSD, s.PGID, s.Before, route)
	}
	if s.Before.Epoch < route.Epoch || s.Before.Epoch >= epoch {
		return opsInFlightOp{}, fmt.Errorf("the dump at epoch %d is not between the route's epoch %d and the held epoch %d", s.Before.Epoch, route.Epoch, epoch)
	}
	if want := fmt.Sprintf("client.%d.%d", gid, incarnation); s.Client != want || len(s.Ops) != 1 {
		return opsInFlightOp{}, fmt.Errorf("%d in-flight ops of %s (want 1 of %s)", len(s.Ops), s.Client, want)
	}
	op := s.Ops[0]
	if op.Reqid != fmt.Sprintf("client.%d.%d:%d", gid, incarnation, op.TID) || op.TID == 0 {
		return op, fmt.Errorf("op identity %s, tid %d", op.Reqid, op.TID)
	}
	if op.PGID != route.PGID+"s"+strconv.Itoa(int(route.Shard)) || op.Epoch != epoch {
		return op, fmt.Errorf("op for %s at epoch %d; want %ss%d at %d", op.PGID, op.Epoch, route.PGID, route.Shard, epoch)
	}
	// do_op finishes the decode of the operations and resets the
	// description (src/osd/PrimaryLogPG.cc:2001-2011); until then the op
	// prints its raw PG and "(undecoded)" in their place
	// (src/messages/MOSDOp.h:622-641).
	if !strings.Contains(op.Description, " (undecoded) ") {
		return op, fmt.Errorf("op description %q shows decoded operations", op.Description)
	}
	// A delayed op reports its delay as its flag point
	// (src/osd/OpRequest.h:116-126, :161-163).
	reached := slices.Index(op.Events, "reached_pg")
	if op.FlagPoint != heldEvent || reached < 0 || !slices.Equal(op.Events[reached+1:], []string{heldEvent}) {
		return op, fmt.Errorf("op is at %q with events %q; want %q, right after reached_pg", op.FlagPoint, op.Events, heldEvent)
	}
	return op, nil
}

// The Go client's APPEND+SETXATTR on an optimized isa pool reaches the
// acting primary and is held there unapplied when that primary's OSD is
// killed. The request names a map epoch the cluster has not published, so the
// pinned PrimaryLogPG::do_request queues it in waiting_for_map before any
// execution stage (src/osd/PrimaryLogPG.cc:1845-1862), and only a map of that
// epoch would requeue it (src/osd/PG.cc:1225-1250). A bracketed native
// snapshot of the primary's op tracker must show exactly that op, delayed on
// the hold event, and an observation of the PG after the snapshots must show
// the interval of the clean placement that the request carried still
// holding. The primary's OSD is then killed through the fixture's forced
// kill; the call must end with an OutcomeUnknownError that keeps its
// original identity, and the client must open no further OSD connection.
//
// Every later claim is judged on the placement and interval it used, never
// on the first map after a fault: the replacement is the judged observation
// of the PG active under the first parity shard (k) with a primary-first
// pg_temp (awaitReplacement), and the native state read under it must be
// followed by that interval still holding; the return is the judged
// observation of the PG active+clean on the original placement under the
// restarted primary in a newer interval (primaryBack). There the native
// object must be unchanged and the returned primary's PG log must hold the
// seed write's identity but not the held one. The caller then resubmits the
// same operations once under the original transaction, which must apply
// once and appear once in that log, and the interval must have held through
// the log reads and the resubmission. A changed interval is reported as
// unattributed and fails the test as unverified; nothing is resent.
//
// A PG below min_size cannot hold this client's request: the replicated-PG
// profiles advertise RADOS_BACKOFF, so a peered, inactive PG installs a
// PG-wide backoff and drops the op (PrimaryLogPG.cc:1868-1893) instead of
// queueing it in waiting_for_active. Not verified: the other PG wait queues,
// a genuinely lagging primary, an orderly stop or partition, other shards'
// logs, and a primary-first renumbered held request (the held op is on
// shard 0).
func erasureRequestHeldScenario(t *testing.T, width erasureWidth) {
	r := startECEpochRun(t, width, 720*time.Second)
	const (
		object          = "ec-held-request"
		attr            = "ec-held"
		heldIncarnation = 21
		seeded          = 1700006000
		mutated         = 1700006001
	)
	seed := bytes.Repeat([]byte{0x5a, 0, 0xff, 'H'}, 1500)
	route, _ := r.healthy(object)
	seedReply := r.write("seed", route, seed, seeded, osd.SnapContext{})
	seedSub := seedReply.Submission
	seedKey := pgHistoryTarget{Type: "client", Num: seedSub.GlobalID, Inc: int32(seedSub.ClientIncarnation), TID: seedSub.Transaction}
	route, since := r.healthy(object)
	pre := poolObserve(t, r.ctx, 1, object, "", "")
	if pre.Code != 0 || !bytes.Equal(pre.Data, seed) || pre.Seconds != seeded || pre.Version != seedReply.UserVersion || xattrInventory(pre)[attr] != "" {
		t.Fatal("native pre-state differs", pre.Code, pre.Version, seedReply.UserVersion, pre.Seconds)
	}
	t.Logf("pre-state: version %d, seed %s, placement epoch %d pg %s acting %v primary osd.%d shard %d, interval since %d", pre.Version, seedKey, route.Epoch, route.PGID, route.Acting, route.ID, route.Shard, since)

	endpoint := osdEndpoint(t, route.Address)
	fc := dialErasureFaultClient(t, r.ctx, r.hash, endpoint)
	defer cleanuptest.Close(fc)
	gid := fc.Snapshot().GlobalID
	o := mutationConnection(t, fc.Client, r.ctx, route)
	dialed := fc.dialSnapshot()
	if dialed[endpoint] != 1 {
		t.Fatal("the held request's connection was not dialed exactly once", dialed)
	}
	tail := []byte("held\x00\xff" + object)
	value := []byte{0, 0xff, 'h'}
	ops := []osd.Operation{
		{Code: osd.Append, Length: uint64(len(tail)), Data: tail},
		{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: attr}, Data: value},
	}
	held := r.request(route, ops...)
	held.ClientIncarnation = heldIncarnation
	held.ModificationTime = osd.Time{Seconds: mutated}
	held.MapEpoch = route.Epoch + heldRequestEpochLead
	// This fingerprints semantic input, excluding the explicitly changed
	// routing and retry envelope. It is not a hash of captured wire bytes.
	fingerprint := func(r osd.Request) [32]byte {
		r.MapEpoch, r.Placement, r.Resubmit, r.RetryAttempt = 0, nil, nil, 0
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal("request fingerprint", err)
		}
		return sha256.Sum256(data)
	}
	originalFingerprint := fingerprint(held)

	type result struct {
		reply osd.Reply
		err   error
	}
	finished := make(chan result, 1)
	callCtx, cancelCall := context.WithCancel(r.ctx)
	defer cancelCall()
	go func() {
		reply, err := o.Request(callCtx, held)
		finished <- result{reply: reply, err: err}
	}()

	// The primary's op tracker must hold the request, delayed for the map,
	// within a bounded number of snapshots.
	var hold opsInFlightOp
	confirmHeldRequest := func() {
		t.Helper()
		err := errors.New("no snapshot taken")
		for attempt := 1; attempt <= 20; attempt++ {
			s := primaryOpsInFlight(t, r.ctx, 1, object, gid, heldIncarnation)
			if hold, err = checkHeldRequest(s, route, gid, heldIncarnation, held.MapEpoch); err == nil {
				t.Logf("held at osd.%d (snapshot %d, %d ops in flight): %s, flag point %s, events %q", s.OSD, attempt, s.NumOps, hold.Description, hold.FlagPoint, hold.Events)
				break
			}
			t.Logf("snapshot %d: %v", attempt, err)
			time.Sleep(500 * time.Millisecond)
		}
		if err != nil {
			t.Fatal("the primary did not hold the request:", err)
		}
		select {
		case early := <-finished:
			t.Fatal("the held request ended before the primary died", early.err)
		default:
		}
		// A second snapshot: the same op is still held and the object unchanged.
		again, err := checkHeldRequest(primaryOpsInFlight(t, r.ctx, 1, object, gid, heldIncarnation), route, gid, heldIncarnation, held.MapEpoch)
		if err != nil || again.TID != hold.TID {
			t.Fatal("the hold did not persist:", err, again.TID, hold.TID)
		}
		if n := poolObserve(t, r.ctx, 1, object, "", ""); n.Version != pre.Version || !bytes.Equal(n.Data, seed) || xattrInventory(n)[attr] != "" {
			t.Fatal("native state changed while the request was held", n.Version, len(n.Data))
		}
		r.heldThrough("the hold at the original primary", object, route)
	}
	confirmHeldRequest()

	outage := r.kill(route.ID)
	// The killed daemon's socket closes, so the session ends the call; the
	// caller's context stays live.
	lost, ended, late := endWithin(finished, 30*time.Second, 5*time.Second, cancelCall)
	if !ended {
		t.Fatal("the session did not end the held request within 30 s after the primary's OSD was killed;", late)
	}
	var unknown *messenger.OutcomeUnknownError
	var server *osd.Error
	sub := lost.reply.Submission
	t.Logf("held request ended by the session: %v; submission tid %d global id %d incarnation %d epoch %d attempt %d placement %+v",
		lost.err, sub.Transaction, sub.GlobalID, sub.ClientIncarnation, sub.MapEpoch, sub.Attempt, sub.Placement)
	if callCtx.Err() != nil {
		t.Fatal("the caller's context ended the held request", callCtx.Err())
	}
	if !errors.As(lost.err, &unknown) || errors.As(lost.err, &server) {
		t.Fatal("expected an unknown outcome without a server result", lost.err)
	}
	if sub.Transaction != hold.TID || sub.GlobalID != gid || sub.ClientIncarnation != heldIncarnation || sub.MapEpoch != held.MapEpoch ||
		sub.Attempt != 0 || sub.Placement == nil || sub.Placement.Primary != route.ID || int8(sub.Placement.Shard) != route.Shard {
		t.Fatal("the unknown outcome lost the identity the primary held", sub, hold.TID)
	}
	_ = o.Close()
	fc.disarm()

	fresh, replacedSince := r.awaitReplacement(object, route, since)
	freshEndpoint := osdEndpoint(t, fresh.Address)
	t.Logf("epoch %d -> %d: primary osd.%d shard %d -> osd.%d shard %d, acting %v -> %v, pg_temp %v primary-first %+v, interval since %d",
		route.Epoch, fresh.Epoch, route.ID, route.Shard, fresh.ID, fresh.Shard, route.Acting, fresh.Acting, fresh.PGTemp, routePrimaryFirst(fresh), replacedSince)
	if fresh.Epoch <= route.Epoch || fresh.Epoch >= held.MapEpoch || slices.Contains(fresh.Acting, route.ID) {
		t.Fatal("new placement does not reflect the killed primary or reached the held epoch", fresh)
	}
	away := poolObserve(t, r.ctx, 1, object, "", "")
	t.Logf("native under the replacement: version %d (pre %d) mtime %d xattr %q", away.Version, pre.Version, away.Seconds, xattrInventory(away)[attr])
	if away.Code != 0 || away.Version != pre.Version || !bytes.Equal(away.Data, seed) || away.Seconds != seeded || xattrInventory(away)[attr] != "" {
		t.Fatal("native state under the replacement differs from the pre-state", away.Version, len(away.Data), away.Seconds)
	}
	if extra := newDials(dialed, fc.dialSnapshot(), endpoint); len(extra) != 0 || fc.dialsTo(freshEndpoint) != 0 {
		t.Fatal("the client reconnected or resent after the unknown outcome:", extra)
	}
	r.heldThrough("the native read under the replacement", object, fresh)

	// Restart the killed OSD and wait for every PG to be clean and for the
	// PG on its original placement under the restarted primary.
	back, _ := r.primaryBack(object, route, outage, replacedSince)
	if back.Epoch >= held.MapEpoch {
		t.Fatalf("the PG is back at epoch %d, at or past the held epoch %d", back.Epoch, held.MapEpoch)
	}
	t.Logf("restored: epoch %d primary osd.%d shard %d acting %v at %s (was %s)", back.Epoch, back.ID, back.Shard, back.Acting, back.Address, route.Address)
	n := poolObserve(t, r.ctx, 1, object, "", "")
	if n.Code != 0 || n.Version != pre.Version || !bytes.Equal(n.Data, seed) || n.Seconds != seeded || n.Nanos != pre.Nanos || !maps.Equal(xattrInventory(n), xattrInventory(pre)) {
		t.Fatal("native state after the return differs from the pre-state", n.Version, pre.Version, len(n.Data), n.Seconds)
	}
	if extra := newDials(dialed, fc.dialSnapshot(), endpoint); len(extra) != 0 {
		t.Fatal("the client connected again before the caller's decision:", extra)
	}
	heldKey := pgHistoryTarget{Type: "client", Num: gid, Inc: heldIncarnation, TID: sub.Transaction}
	nearMiss := pgHistoryTarget{Type: "client", Num: gid, Inc: int32(seedSub.ClientIncarnation), TID: sub.Transaction}
	if nearMiss.Inc == heldIncarnation {
		nearMiss.Inc++
	}
	verifyMissingHistory := func() {
		t.Helper()
		// The primary's return re-peers the PGs it holds, so the map may still
		// advance; an epoch-only rejection is retained and captured again.
		history := settledPGHistory(t, r.ctx, 1, object, []pgHistoryTarget{seedKey, heldKey, nearMiss}, nil)
		requirePGHistoryOnRoute(t, history, back)
		if got := history.Targets[0].Locations; len(got) != 1 || got[0].Tier != "log" || got[0].Object != hobjectHead(back) || got[0].Version != replayVersion(seedReply) {
			t.Fatalf("the returned primary's log does not hold the seed write once at %s: %+v", replayVersion(seedReply), got)
		}
		if len(history.Targets[1].Locations) != 0 || len(history.Targets[2].Locations) != 0 {
			t.Fatalf("the returned primary's log holds the held identity: %+v %+v", history.Targets[1].Locations, history.Targets[2].Locations)
		}
	}
	verifyMissingHistory()

	resubmitOnce := func() {
		t.Helper()
		// The caller's explicit decision: resubmit the same operations once
		// under the original identity to the returned primary.
		ro := mutationConnection(t, fc.Client, r.ctx, back)
		defer cleanuptest.Close(ro)
		retry := r.request(back, ops...)
		retry.ClientIncarnation = heldIncarnation
		retry.ModificationTime = held.ModificationTime
		retry.Resubmit, retry.RetryAttempt = &sub, 1
		if fingerprint(retry) != originalFingerprint {
			t.Fatal("explicit retry changed the semantic request fingerprint")
		}
		retryCtx, stop := context.WithTimeout(r.ctx, 30*time.Second)
		reply, err := ro.Request(retryCtx, retry)
		stop()
		if err != nil {
			t.Fatal("explicit resubmission to the returned primary:", err)
		}
		t.Logf("resubmission: tid %d code %d flags %#x user version %d replay %s attempt %d epoch %d", reply.Transaction, reply.Code, reply.Flags, reply.UserVersion, replayVersion(reply), reply.RetryAttempt, reply.MapEpoch)
		if reply.Transaction != sub.Transaction || reply.Code != 0 || reply.Flags&cephosd.FlagOnDisk == 0 || reply.RetryAttempt != 1 || reply.UserVersion <= pre.Version ||
			reply.Submission.Transaction != sub.Transaction || reply.Submission.MapEpoch != back.Epoch || reply.Submission.GlobalID != gid || reply.Submission.ClientIncarnation != heldIncarnation {
			t.Fatal("resubmission receipt differs", reply.Transaction, reply.Code, reply.Flags, reply.RetryAttempt, reply.UserVersion)
		}
		final := poolObserve(t, r.ctx, 1, object, "", "")
		if final.Code != 0 || !bytes.Equal(final.Data, append(bytes.Clone(seed), tail...)) || bytes.Count(final.Data, tail) != 1 || final.Version != reply.UserVersion ||
			final.Seconds != mutated || xattrInventory(final)[attr] != string(value) {
			t.Fatal("native state after the resubmission differs", len(final.Data), final.Version, reply.UserVersion, final.Seconds)
		}
		after := settledPGHistory(t, r.ctx, 1, object, []pgHistoryTarget{seedKey, heldKey, nearMiss}, nil)
		requirePGHistoryOnRoute(t, after, back)
		if got := after.Targets[1].Locations; len(got) != 1 || got[0].Tier != "log" || got[0].Version != replayVersion(reply) || got[0].Object != hobjectHead(back) ||
			len(after.Targets[0].Locations) != 1 || len(after.Targets[2].Locations) != 0 {
			t.Fatalf("the returned primary's log after the resubmission: seed %+v held %+v near miss %+v", after.Targets[0].Locations, got, after.Targets[2].Locations)
		}

		// Exactly one attempt at the returned primary, which may listen on the
		// endpoint it had before or on another one, and no other OSD dial.
		if err := checkOneDial(dialed, fc.dialSnapshot(), endpoint, osdEndpoint(t, back.Address)); err != nil {
			t.Fatal("the resubmission did not open exactly its one connection:", err)
		}
		r.heldThrough("the log reads and the resubmission at the returned primary", object, back)
		t.Logf("applied once by the resubmission at %s, version %d -> %d, tail count %d; the original outcome stays unknown", replayVersion(reply), pre.Version, final.Version, bytes.Count(final.Data, tail))
	}
	resubmitOnce()
}

// TestCephOSDErasureOptimizedK2M2RequestHeldAtDyingPrimaryIntegration is
// erasureRequestHeldScenario on optimized isa k=2,m=2 (four OSDs).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2RequestHeldAtDyingPrimaryIntegration(t *testing.T) {
	erasureRequestHeldScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1RequestHeldAtDyingPrimaryIntegration is
// erasureRequestHeldScenario on optimized isa k=3,m=1 (four OSDs; nonprimary
// shards {1,2}, so parity shard 3 leads after the loss of shard 0).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1RequestHeldAtDyingPrimaryIntegration(t *testing.T) {
	erasureRequestHeldScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2RequestHeldAtDyingPrimaryIntegration is
// erasureRequestHeldScenario on optimized isa k=4,m=2 (six OSDs; nonprimary
// shards {1,2,3}, so parity shard 4 leads after the loss of shard 0).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2RequestHeldAtDyingPrimaryIntegration(t *testing.T) {
	erasureRequestHeldScenario(t, erasureK4M2)
}

// heldSnapshot builds one synthetic receipt of PG 3.7's primary osd.3 holding
// client.4171.21:5 for epoch 1025 while the placement is at epoch 25. No
// daemon produced it.
func heldSnapshot() (opsInFlightSnapshot, osdFixtureOracle) {
	_, route := pgIntervalChange()
	before, after := route, route
	before.Up, before.Acting, after.Up, after.Acting = slices.Clone(route.Up), slices.Clone(route.Acting), slices.Clone(route.Up), slices.Clone(route.Acting)
	events := []string{"initiated", "throttled", "header_read", "all_read", "dispatched", "queued_for_pg", "reached_pg", heldEvent}
	return opsInFlightSnapshot{Complete: true, Before: before, After: after, OSD: 3, PGID: "3.7", NumOps: 2, Client: "client.4171.21",
		Ops: []opsInFlightOp{{Index: 1, Reqid: "client.4171.21:5", TID: 5, PGID: "3.7s0", Epoch: 1025, FlagPoint: heldEvent, Events: events,
			Description: "osd_op(client.4171.21:5 3.7s0 3.d6c2a1e7 (undecoded) ondisk+write+returnvec e1025)"}}}, route
}
