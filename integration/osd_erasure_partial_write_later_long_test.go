package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

// What a nonprimary data shard of an optimized erasure-coded PG holds after
// a partial write left it out, in the two later states the pinned source
// (Ceph v20.2.4) makes deterministic without any fault:
//
//   - A later write of the same interval that names the shard carries only
//     its own log entries (src/osd/ECCommon.cc:812-889 builds each sub-write
//     from the operation's entries), and a shard's log accepts an entry
//     whose version is newer than its head without the versions in between
//     (src/osd/PGLog.h:653-675). The shard then holds the entries before and
//     after the write it was left out of, and not that one.
//   - At the next peering the primary applies the partial-write range it
//     recorded for the shard to the shard's info (src/osd/PeeringState.cc
//     :324-364, :422-428), finds it up to date and activates it with its
//     info alone (:3026-3051). The shard merges the ranges and advances its
//     own last_update, last_complete and log head to the end of its range
//     (:369-434, :7296-7347) without receiving the entry. The first write of
//     the new interval names every shard (src/osd/ECCommon.cc:998-1010,
//     src/osd/ECTransaction.cc:597-603).
//
// These consumer helpers are test-only and nothing is exported.

// shardWrite is one acknowledged write of a control's object, in the order
// of the replies: the replay version of its reply and the shards the pinned
// primary names for it.
type shardWrite struct {
	label   string
	version string
	named   []int
}

// shardLogState is what one shard's own log shows for a sequence of
// acknowledged writes. A write that is not held is an observation of that
// copy at capture time; it says nothing about eviction or loss.
type shardLogState struct {
	// Held[i] says that the i-th write's entry is in the log.
	Held []bool
	// Head is the log's head. Past says that it is newer than the last
	// entry: the version of a write whose entry the shard does not hold.
	Head string
	Past bool
}

func (s shardLogState) String() string {
	text := "holds"
	for i, held := range s.Held {
		if held {
			text += " #" + strconv.Itoa(i+1)
		}
	}
	if s.Past {
		return text + ", head " + s.Head + " past its last entry"
	}
	return text + ", head " + s.Head + " at its last entry"
}

// shardLogObservation reads one shard's receipt as a selection of the
// acknowledged writes. Every held write must be exactly one ordinary
// successful modify entry of the object at the write's replay version that
// names the write's shards (the dump's empty set for every shard), the held
// entries must be all of the log's entries in the order of the writes, and
// the first write, which created the head, must be held. The head is either
// the last entry or, when the receipt reports it past the entries, the
// version of a later write that is not held. Every other shape contradicts
// the acknowledged writes and is refused.
func shardLogObservation(shard shardHistoryShard, locations [][]pgHistoryLocation, object string, writes []shardWrite, shards int) (shardLogState, error) {
	none := shardLogState{}
	if len(writes) == 0 || len(locations) != len(writes) || shards < 2 {
		return none, fmt.Errorf("%d writes with %d position lists over %d shards", len(writes), len(locations), shards)
	}
	state := shardLogState{Held: make([]bool, len(writes)), Head: shard.Head}
	next, last := 0, ""
	for i, write := range writes {
		if len(locations[i]) == 0 {
			continue
		}
		index, err := writeEntry(locations[i], object, write.version)
		if err != nil {
			return none, fmt.Errorf("%s: %w", write.label, err)
		}
		if index != next || index >= len(shard.Entries) || shard.Entries[index].Version != write.version {
			return none, fmt.Errorf("%s: its entry %d is not entry %d of the log: %+v", write.label, index, next, shard.Entries)
		}
		named := write.named
		if len(named) == shards {
			// The pinned writer stores the empty set for every shard.
			named = nil
		}
		if len(write.named) == 0 || !slices.Equal(shard.Entries[index].WrittenShards, named) {
			return none, fmt.Errorf("%s: its entry names shards %v; want %v", write.label, shard.Entries[index].WrittenShards, write.named)
		}
		state.Held[i], next, last = true, next+1, write.version
	}
	if !state.Held[0] {
		return none, fmt.Errorf("the %s, which created the head, is not held", writes[0].label)
	}
	if next != len(shard.Entries) || shard.LogEntries != len(shard.Entries) {
		return none, fmt.Errorf("the log holds %d entries (%d listed); %d belong to the acknowledged writes: %+v", shard.LogEntries, len(shard.Entries), next, shard.Entries)
	}
	if shard.LastEntry != last || shard.LastUpdate != shard.Head || shard.LastComplete != shard.Head {
		return none, fmt.Errorf("the log's last entry is %s, its head %s, last_update %s, last_complete %s; the last held write is at %s",
			shard.LastEntry, shard.Head, shard.LastUpdate, shard.LastComplete, last)
	}
	if !shard.HeadPastEntries {
		if shard.Head != last {
			return none, fmt.Errorf("the log's head %s is not its last entry %s", shard.Head, last)
		}
		return state, nil
	}
	state.Past = true
	// A head past the entries must be a later write that this shard was
	// left out of, not the last held one and not a foreign version.
	ahead := slices.IndexFunc(writes, func(write shardWrite) bool { return write.version == shard.Head })
	if ahead < 0 || slices.Contains(state.Held[ahead:], true) {
		return none, fmt.Errorf("the log's head %s is past its last entry %s and is not a later write without an entry", shard.Head, last)
	}
	return state, nil
}

// shardLogExpected restates what the pinned source leaves in one shard's own
// log after the writes, in a PG that holds nothing else, lost nothing and
// recovered nothing: exactly the entries of the writes that name the shard.
// Its head is its last entry. Only when the PG peered after the last write
// and that write did not name the shard is the head at that write, without
// its entry. The first write must name every shard.
func shardLogExpected(writes []shardWrite, shard, shards int, peered bool) (shardLogState, error) {
	if len(writes) == 0 || shard < 0 || shard >= shards || len(writes[0].named) != shards {
		return shardLogState{}, fmt.Errorf("%d writes over %d shards, the first of which must name every shard, do not cover shard %d", len(writes), shards, shard)
	}
	state := shardLogState{Held: make([]bool, len(writes))}
	for i, write := range writes {
		if state.Held[i] = slices.Contains(write.named, shard); state.Held[i] {
			state.Head = write.version
		}
	}
	if last := len(writes) - 1; peered && !state.Held[last] {
		state.Head, state.Past = writes[last].version, true
	}
	return state, nil
}

// nonprimarySpan is an overwrite of the first stripe that starts a few bytes
// into shard 1's chunk and ends with tail inside the last data shard's
// chunk, so that it touches every nonprimary data shard of a pool without a
// chunk mapping: k-2 whole chunks of filler before tail. On k=2 it is tail
// alone, inside shard 1's chunk. tail must be shorter than chunk-5 bytes.
func nonprimarySpan(chunk uint64, k int, tail []byte) (uint64, []byte) {
	return chunk + 5, append(bytes.Repeat([]byte{0x6c}, int(chunk)*(k-2)), tail...)
}

// partialWriteRecordsAmong says whether a shard's partial-write records are
// exactly one of the allowed lists.
func partialWriteRecordsAmong(got []shardPartialWrite, allowed ...[]shardPartialWrite) bool {
	return slices.ContainsFunc(allowed, func(list []shardPartialWrite) bool { return slices.Equal(got, list) })
}

// pgIntervalInfo is the projection of one pg_info_t of a native pg query
// reply: the primary's own info, or its view of one peer.
type pgIntervalInfo struct {
	Peer               string              `json:"peer"`
	PGID               string              `json:"pgid"`
	Shard              int                 `json:"shard"`
	LastUpdate         string              `json:"last_update"`
	LastComplete       string              `json:"last_complete"`
	LogTail            string              `json:"log_tail"`
	PartialWrites      []shardPartialWrite `json:"partial_writes_last_complete"`
	PartialWritesEpoch uint32              `json:"partial_writes_last_complete_epoch"`
}

type pgIntervalQuery struct {
	State             string           `json:"state"`
	Epoch             uint32           `json:"epoch"`
	Up                []int32          `json:"up"`
	Acting            []int32          `json:"acting"`
	SameIntervalSince uint32           `json:"same_interval_since"`
	LastEpochStarted  uint32           `json:"last_epoch_started"`
	Info              pgIntervalInfo   `json:"info"`
	Peers             []pgIntervalInfo `json:"peers"`
	// The target sets the primary prints when they are not empty, each
	// member as osd(shard); the oracle reports an absent one as empty.
	BackfillTargets        []string `json:"backfill_targets"`
	AsyncRecoveryTargets   []string `json:"async_recovery_targets"`
	ActingRecoveryBackfill []string `json:"acting_recovery_backfill"`
}

// pgIntervalObservation is two native placement records around one pg query
// of the primary. A record that could not be read is nil.
type pgIntervalObservation struct {
	Before           *osdFixtureOracle `json:"before"`
	After            *osdFixtureOracle `json:"after"`
	PlacementFailure string            `json:"placement_failure"`
	Code             int               `json:"code"`
	Query            *pgIntervalQuery  `json:"query"`
	QueryFailure     string            `json:"query_failure"`
}

// pgIntervalReceipt is the owned-pool oracle's record of one `pg repeer`
// command and of the observations around it (tools/osd_pg_interval_oracle.py),
// or of one observation without a command (action show).
type pgIntervalReceipt struct {
	Action            string                `json:"action"`
	Origin            osdFixtureOracle      `json:"origin"`
	OriginObservation pgIntervalObservation `json:"origin_observation"`
	Command           map[string]string     `json:"command"`
	CommandSent       bool                  `json:"command_sent"`
	CommandCode       *int                  `json:"command_code"`
	CommandStatus     string                `json:"command_status"`
	Observation       pgIntervalObservation `json:"observation"`
	Observations      int                   `json:"observations"`
	ElapsedMillis     int64                 `json:"elapsed_ms"`
	Settled           bool                  `json:"settled"`
	Failures          []string              `json:"failures"`
}

// cleanOn requires one observation to be two identical placement records
// around a query that the primary of that placement answered for its own
// shard as exactly active+clean, with the placement's sets and no pg_temp,
// at a map epoch that is not behind the placement's.
func (o pgIntervalObservation) cleanOn() error {
	if o.Before == nil || o.After == nil || !reflect.DeepEqual(o.Before, o.After) {
		return fmt.Errorf("the placement records around the query differ or are missing: %s", o.PlacementFailure)
	}
	p := *o.Before
	if p.PGTemp || !slices.Equal(p.Up, p.Acting) || p.ID != p.PrimaryID || p.PoolType != 3 || p.Shard < 0 || int(p.Shard) >= len(p.Acting) || p.Acting[p.Shard] != p.PrimaryID {
		return fmt.Errorf("the placement is not a primary on its own shard of equal up and acting sets without a pg_temp: %+v", p)
	}
	q := o.Query
	if q == nil || o.Code != 0 || o.QueryFailure != "" {
		return fmt.Errorf("no complete pg query reply: code %d, %s", o.Code, o.QueryFailure)
	}
	if q.State != "active+clean" || !slices.Equal(q.Up, p.Acting) || !slices.Equal(q.Acting, p.Acting) {
		return fmt.Errorf("the primary reports %q with up %v and acting %v; the placement has %v", q.State, q.Up, q.Acting, p.Acting)
	}
	if q.Info.PGID != p.PGID+"s"+strconv.Itoa(int(p.Shard)) || q.Info.Shard != int(p.Shard) {
		return fmt.Errorf("the query was answered for %s shard %d, not for shard %d of %s", q.Info.PGID, q.Info.Shard, p.Shard, p.PGID)
	}
	if q.SameIntervalSince == 0 || q.SameIntervalSince > p.Epoch || q.LastEpochStarted < q.SameIntervalSince {
		return fmt.Errorf("the interval started at epoch %d and the PG at epoch %d; the placement is at epoch %d", q.SameIntervalSince, q.LastEpochStarted, p.Epoch)
	}
	if q.Epoch < p.Epoch {
		// A primary behind the placement's map may still have an interval
		// change ahead of it.
		return fmt.Errorf("the primary is at map epoch %d, behind the placement's epoch %d", q.Epoch, p.Epoch)
	}
	return nil
}

// samePlacement compares two placement records in everything but the epoch.
func samePlacement(a, b osdFixtureOracle) bool {
	a.Epoch = b.Epoch
	return reflect.DeepEqual(a, b)
}

// checkPGInterval rechecks the receipt of one owned interval change
// independently of the oracle's judgement: exactly one accepted `pg repeer`
// of the PG the requests used, a clean starting point on that placement,
// and a clean observation of the same placement at a newer epoch in an
// interval that started after the one before the command.
func checkPGInterval(r pgIntervalReceipt, route osdFixtureOracle) error {
	if r.Action != "repeer" || !r.Settled || len(r.Failures) != 0 {
		return fmt.Errorf("the PG did not settle in a newer interval: action %q, %q", r.Action, r.Failures)
	}
	if !r.CommandSent || r.CommandCode == nil || *r.CommandCode != 0 || !reflect.DeepEqual(r.Command, map[string]string{"prefix": "pg repeer", "pgid": route.PGID}) {
		return fmt.Errorf("not one accepted pg repeer of %s: sent %t, %v, %q", route.PGID, r.CommandSent, r.Command, r.CommandStatus)
	}
	if !samePlacement(r.Origin, route) || r.Origin.Epoch < route.Epoch {
		return fmt.Errorf("the command's starting placement %+v is not the one the requests used: %+v", r.Origin, route)
	}
	if err := r.OriginObservation.cleanOn(); err != nil {
		return fmt.Errorf("starting point: %w", err)
	}
	if !reflect.DeepEqual(*r.OriginObservation.Before, r.Origin) {
		return fmt.Errorf("the starting point was observed on %+v, not on %+v", *r.OriginObservation.Before, r.Origin)
	}
	if err := r.Observation.cleanOn(); err != nil {
		return fmt.Errorf("after the command: %w", err)
	}
	settled, before, after := *r.Observation.Before, r.OriginObservation.Query, r.Observation.Query
	if !samePlacement(settled, r.Origin) || settled.Epoch <= r.Origin.Epoch {
		return fmt.Errorf("the placement after the command %+v is not the starting placement at a newer epoch: %+v", settled, r.Origin)
	}
	if after.SameIntervalSince <= before.SameIntervalSince || after.SameIntervalSince <= r.Origin.Epoch {
		return fmt.Errorf("the interval started at epoch %d; before the command, at epoch %d, it had started at %d", after.SameIntervalSince, r.Origin.Epoch, before.SameIntervalSince)
	}
	if r.Observations < 1 {
		return errors.New("the receipt counts no observation after the command")
	}
	return nil
}

// checkPGIntervalShown rechecks one observation without a command: the PG
// is clean on the given placement, at its epoch or a newer one.
func checkPGIntervalShown(r pgIntervalReceipt, route osdFixtureOracle) error {
	if r.Action != "show" || !r.Settled || len(r.Failures) != 0 || r.CommandSent || r.Command != nil {
		return fmt.Errorf("not a clean observation without a command: action %q, %q", r.Action, r.Failures)
	}
	if err := r.Observation.cleanOn(); err != nil {
		return err
	}
	if seen := *r.Observation.Before; !samePlacement(seen, route) || seen.Epoch < route.Epoch {
		return fmt.Errorf("the PG is on %+v, not on %+v", seen, route)
	}
	return nil
}

// showInterval observes the PG without a command until it is clean on the
// run's placement, in at most fifteen observations a second apart: a PG of
// a pool that was just created, or one that was just written, may still be
// on its way there.
func (r *partialWriteRun) showInterval() pgIntervalReceipt {
	r.t.Helper()
	var err error
	for attempt := 0; attempt < 15; attempt++ {
		shown := nativePool(r.t, r.ctx, "pginterval", map[string]any{"action": "show", "slot": partialWriteSlot, "object": partialWriteObject, "origin": r.route}).PGInterval
		if err = checkPGIntervalShown(shown, r.route); err == nil {
			return shown
		}
		time.Sleep(time.Second)
	}
	r.t.Fatalf("the PG is not clean on the placement the requests use: %v", err)
	return pgIntervalReceipt{}
}

// waitPrimaryRecords observes the live primary until its own info holds
// exactly the partial-write records, within a bounded number of
// observations. The primary writes them when it rolls the entry forward,
// which no client reply waits for; the interval change below relies on them.
// Every observation must report the interval since started, in which the
// writes, reads and captures before it were made: the accepted one shows
// that interval held through them.
func (r *partialWriteRun) waitPrimaryRecords(records []shardPartialWrite, started uint32) {
	r.t.Helper()
	var got []shardPartialWrite
	for attempt := 1; attempt <= 15; attempt++ {
		q := r.showInterval().Observation.Query
		if q.SameIntervalSince != started {
			r.t.Fatalf("unattributed: the PG's interval started at epoch %d before the writes and at epoch %d at observation %d of the partial-write records", started, q.SameIntervalSince, attempt)
		}
		if got = q.Info.PartialWrites; slices.Equal(got, records) {
			r.t.Logf("the live primary's info holds the partial-write records %+v (observation %d)", got, attempt)
			return
		}
		time.Sleep(time.Second)
	}
	r.t.Fatalf("the live primary's info holds the partial-write records %+v, not %+v", got, records)
}

// changeInterval ends the PG's interval once with the owned `pg repeer`
// control and requires the PG to settle clean on its original placement in
// a newer interval. No daemon stops and no other PG is touched. It then
// adopts the placement at the new epoch for the requests that follow. The
// cleanup proves that the PG is back on its original placement without a
// pg_temp before the pool is removed.
func (r *partialWriteRun) changeInterval() pgIntervalReceipt {
	r.t.Helper()
	origin := r.route
	r.t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		var err error
		for attempt := 0; attempt < 20; attempt++ {
			shown := nativePool(r.t, cleanup, "pginterval", map[string]any{"action": "show", "slot": partialWriteSlot, "object": partialWriteObject, "origin": origin}).PGInterval
			if err = checkPGIntervalShown(shown, origin); err == nil {
				r.t.Logf("restored: pg %s is active+clean at epoch %d on up %v acting %v primary osd.%d without a pg_temp", origin.PGID, shown.Observation.Before.Epoch,
					shown.Observation.Before.Up, shown.Observation.Before.Acting, shown.Observation.Before.PrimaryID)
				return
			}
			time.Sleep(time.Second)
		}
		r.t.Error("the PG did not return to its original placement:", err)
	})
	changed := nativePool(r.t, r.ctx, "pginterval", map[string]any{"action": "repeer", "slot": partialWriteSlot, "object": partialWriteObject}).PGInterval
	if text, err := json.Marshal(changed); err == nil {
		r.t.Logf("interval change receipt: %s", text)
	}
	if err := checkPGInterval(changed, origin); err != nil {
		r.t.Fatal(err)
	}
	before, after := changed.OriginObservation.Query, changed.Observation.Query
	r.t.Logf("pg %s: epoch %d -> %d, interval since %d -> %d, up %v acting %v primary osd.%d shard %d unchanged, %d observations in %d ms",
		origin.PGID, changed.Origin.Epoch, changed.Observation.Before.Epoch, before.SameIntervalSince, after.SameIntervalSince,
		origin.Up, origin.Acting, origin.PrimaryID, origin.Shard, changed.Observations, changed.ElapsedMillis)
	for _, peer := range append([]pgIntervalInfo{after.Info}, after.Peers...) {
		r.t.Logf("live primary after the change: %s %s last_update %s last_complete %s, partial-write records %+v at epoch %d",
			peer.PGID, peer.Peer, peer.LastUpdate, peer.LastComplete, peer.PartialWrites, peer.PartialWritesEpoch)
	}
	fresh := poolPlace(r.t, r.ctx, partialWriteSlot, partialWriteObject, "")
	if !reflect.DeepEqual(fresh, *changed.Observation.After) {
		r.t.Fatalf("placement moved after the PG settled: %+v vs %+v", fresh, *changed.Observation.After)
	}
	r.facts.checkPlacement(r.t, fresh)
	_ = r.connection.Close()
	r.route = fresh
	r.connection = mutationConnection(r.t, r.client, r.ctx, fresh)
	return changed
}

// read sends one Go read of the whole object exactly once and requires the
// expected bytes.
func (r *partialWriteRun) read(label string, incarnation uint32) osd.Reply {
	r.t.Helper()
	message := r.request(r.route, osd.Operation{Code: osd.Read, Length: uint64(len(r.data) + 64)})
	message.ClientIncarnation = incarnation
	reply, err := r.connection.Request(r.ctx, message)
	if err != nil || reply.Code != 0 || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 {
		r.t.Fatalf("%s: err=%v code=%d; not resent", label, err, reply.Code)
	}
	if !bytes.Equal(reply.Operations[0].Data, r.data) {
		r.t.Fatalf("%s returned %d bytes that differ from the %d expected", label, len(reply.Operations[0].Data), len(r.data))
	}
	return reply
}

// requireShardLogs requires every acting shard's own log to be exactly what
// shardLogExpected restates for the writes, and its partial-write records to
// be one of the lists records returns for that shard. peered says that the
// PG peered after the last write.
func (r *partialWriteRun) requireShardLogs(label string, primary pgHistorySnapshot, shards shardHistorySnapshot, object string, writes []shardWrite, peered bool, records func(shard int) [][]shardPartialWrite) {
	r.t.Helper()
	for i, write := range writes {
		if _, err := writeEntry(primary.Targets[i].Locations, object, write.version); err != nil {
			r.t.Fatalf("%s, live primary, %s: %v", label, write.label, err)
		}
	}
	if last := writes[len(writes)-1].version; primary.Head != last || primary.LogEntries != len(writes) {
		r.t.Fatalf("%s: the live primary's log holds %d entries and ends at %s, not the %d writes ending at %s", label, primary.LogEntries, primary.Head, len(writes), last)
	}
	for i, shard := range shards.Shards {
		// Acting index i is shard i: the capture selected and the store
		// returned collection <pgid>s<i>. The role follows from the native
		// width and nonprimary shards, never from the wire targets.
		role := erasureShardRole(i, r.width.k, r.facts.nonprimary)
		locations := make([][]pgHistoryLocation, len(writes))
		for j := range writes {
			locations[j] = shard.Targets[j].Locations
		}
		observed, err := shardLogObservation(shard, locations, object, writes, r.facts.size)
		if err != nil {
			r.t.Fatalf("%s: shard %s (osd.%d, %s) contradicts the acknowledged writes: %v", label, shard.SPG, shard.OSD, role, err)
		}
		r.t.Logf("%s: shard %s (osd.%d, %s) %s; last entry %s, last_update %s, last_complete %s, entries %+v, partial-write records %+v at epoch %d",
			label, shard.SPG, shard.OSD, role, observed, shard.LastEntry, shard.LastUpdate, shard.LastComplete, shard.Entries, shard.PartialWrites, shard.PartialWritesEpoch)
		expected, err := shardLogExpected(writes, i, r.facts.size, peered)
		if err != nil {
			r.t.Fatal(err)
		}
		if !reflect.DeepEqual(observed, expected) {
			r.t.Fatalf("%s: shard %s (osd.%d, %s) %s; the writes %+v require that it %s", label, shard.SPG, shard.OSD, role, observed, writes, expected)
		}
		if allowed := records(i); !partialWriteRecordsAmong(shard.PartialWrites, allowed...) {
			r.t.Fatalf("%s: shard %s (osd.%d, %s) holds the partial-write records %+v; want one of %+v", label, shard.SPG, shard.OSD, role, shard.PartialWrites, allowed)
		}
	}
}

func (r *partialWriteRun) everyShard() []int {
	shards := make([]int, r.facts.size)
	for i := range shards {
		shards[i] = i
	}
	return shards
}

// erasurePartialWriteLaterWriteScenario: after the partial overwrite of the
// first control, which leaves the nonprimary data shards out, the Go client
// overwrites bytes from inside shard 1's chunk through the last data
// shard's chunk in the same interval. The write is acknowledged and read
// back natively, and every acting shard's store is captured again. The
// later write's entry must be held by every shard, the nonprimary data
// shards included, and name every shard. Those shards must still not hold
// the entry of the overwrite they were left out of: each one's own log
// holds the full write and the later write, with its head at the later
// write. The PG must have stayed
// in one interval. This states what each shard's own log holds at capture
// time; it claims nothing about eviction, loss or replay.
func erasurePartialWriteLaterWriteScenario(t *testing.T, width erasureWidth) {
	run := startPartialWriteRun(t, width, 600*time.Second)
	started := run.showInterval().Observation.Query.SameIntervalSince
	state := run.partialOverwrite()
	const laterIncarnation = 11
	offset, later := nonprimarySpan(run.stripe/uint64(run.width.k), run.width.k, []byte("later\x00\xffwrite"))
	written, skipped := run.plan(offset, len(later))
	if len(skipped) != 0 {
		t.Fatalf("the later write [%d,+%d) names shards %v and leaves out %v; this control needs every shard named", offset, len(later), written, skipped)
	}
	reply := run.overwrite("later write", laterIncarnation, 1700009102, offset, later)
	if reply.UserVersion <= state.patched.UserVersion {
		t.Fatal("the later write did not advance the user version", state.patched.UserVersion, reply.UserVersion)
	}
	key := run.key(laterIncarnation, reply)
	writes := []shardWrite{
		{label: "full write", version: state.want.full, named: run.everyShard()},
		{label: "partial overwrite", version: state.want.patch, named: state.want.written},
		{label: "later write", version: replayVersion(reply), named: written},
	}
	t.Logf("later write %s [%d,+%d) at %s, user version %d, names shards %v", key, offset, len(later), writes[2].version, reply.UserVersion, written)

	// No shard may show a head past its entries: nothing peered.
	primary, shards := run.capture([]pgHistoryTarget{state.fullKey, state.patchKey, key}, state.misses, nil)
	run.requireShardLogs("after the later write", primary, shards, state.want.object, writes, false, func(shard int) [][]shardPartialWrite {
		if slices.Contains(run.facts.nonprimary, shard) {
			// A nonprimary shard records nothing (pinned
			// src/osd/PGBackend.cc:424-428).
			return [][]shardPartialWrite{nil}
		}
		// No reply waits for a roll-forward. That of the overwrite records
		// the range of each left-out shard; that of the later write, which
		// names every shard, resets an existing record to that write and
		// adds none (pinned :419-421, :474-490).
		var partial, reset []shardPartialWrite
		for _, left := range state.want.skipped() {
			partial = append(partial, shardPartialWrite{Shard: left, From: state.want.full, To: state.want.patch})
			reset = append(reset, shardPartialWrite{Shard: left, From: writes[2].version, To: writes[2].version})
		}
		allowed := [][]shardPartialWrite{partial, reset}
		if len(state.shards.Shards[shard].PartialWrites) == 0 {
			// The first capture preceded the overwrite's roll-forward on
			// this shard, so the second may precede it as well.
			allowed = append(allowed, nil)
		}
		return allowed
	})
	if ended := run.showInterval().Observation.Query.SameIntervalSince; ended != started {
		t.Fatalf("the PG's interval started at epoch %d before the writes and at epoch %d after the last capture", started, ended)
	}
	t.Logf("the PG stayed in the interval that started at epoch %d", started)
}

// TestCephOSDErasureOptimizedK2M2PartialWriteLaterWriteShardHistoryIntegration is erasurePartialWriteLaterWriteScenario on optimized isa
// k=2,m=2 (four OSDs; nonprimary shard {1}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2PartialWriteLaterWriteShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteLaterWriteScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1PartialWriteLaterWriteShardHistoryIntegration is erasurePartialWriteLaterWriteScenario on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1PartialWriteLaterWriteShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteLaterWriteScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2PartialWriteLaterWriteShardHistoryIntegration is erasurePartialWriteLaterWriteScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-pg-interval,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2PartialWriteLaterWriteShardHistoryIntegration(t *testing.T) {
	erasurePartialWriteLaterWriteScenario(t, erasureK4M2)
}

// shardLogReceipt builds one synthetic shard receipt and the positions of
// three writes in it; no daemon produced it. held selects the writes whose
// entries the shard holds; head is its log head, last its last entry.
func shardLogReceipt(held [3]bool, head, last string) (shardHistoryShard, [][]pgHistoryLocation, []shardWrite) {
	zero := 0
	writes := []shardWrite{{label: "full write", version: "25'1", named: []int{0, 1, 2, 3}}, {label: "partial overwrite", version: "25'2", named: []int{0, 2, 3}}, {label: "later write", version: "25'3", named: []int{0, 1, 2, 3}}}
	shard := shardHistoryShard{Index: 1, SPG: "3.7s1", Head: head, LastEntry: last, LastUpdate: head, LastComplete: head, HeadPastEntries: head != last}
	locations := make([][]pgHistoryLocation, len(writes))
	for i, write := range writes {
		if !held[i] {
			continue
		}
		named := write.named
		if len(named) == 4 {
			named = nil
		}
		locations[i] = []pgHistoryLocation{{Tier: "log", Index: len(shard.Entries), Version: write.version, Op: "modify", Object: "3:e65c9b8f:::obj:head", ReturnCode: &zero}}
		shard.Entries = append(shard.Entries, shardLogEntry{Version: write.version, WrittenShards: named})
	}
	shard.LogEntries = len(shard.Entries)
	return shard, locations, writes
}

// pgIntervalChange builds one synthetic receipt of an owned interval change
// of PG 3.7 on acting [3 2 1 0]: clean at epoch 25 in the interval that
// started at 24, then clean at epoch 28 in the interval that started at 27.
// No daemon produced it.
func pgIntervalChange() (pgIntervalReceipt, osdFixtureOracle) {
	route := osdFixtureOracle{Up: []int32{3, 2, 1, 0}, Acting: []int32{3, 2, 1, 0}, Replicas: 4, MinSize: 3, Pool: 3, Name: "obj", ID: 3, PrimaryID: 3, Shard: 0,
		PoolType: 3, Nonprimary: 1, Epoch: 25, Hash: 7, PG: 7, RawPGID: "3.7", PGID: "3.7", Address: "v2:192.0.2.7:6800/1"}
	observe := func(epoch, since, started uint32) pgIntervalObservation {
		before, after := route, route
		before.Up, before.Acting, after.Up, after.Acting = slices.Clone(route.Up), slices.Clone(route.Acting), slices.Clone(route.Up), slices.Clone(route.Acting)
		before.Epoch, after.Epoch = epoch, epoch
		return pgIntervalObservation{Before: &before, After: &after, Query: &pgIntervalQuery{State: "active+clean", Epoch: epoch, Up: slices.Clone(route.Up), Acting: slices.Clone(route.Acting),
			SameIntervalSince: since, LastEpochStarted: started, Info: pgIntervalInfo{PGID: "3.7s0", Shard: 0, LastUpdate: "25'2", LastComplete: "25'2"}}}
	}
	zero := 0
	return pgIntervalReceipt{Action: "repeer", Origin: route, OriginObservation: observe(25, 24, 25), Command: map[string]string{"prefix": "pg repeer", "pgid": "3.7"},
		CommandSent: true, CommandCode: &zero, Observation: observe(28, 27, 28), Observations: 6, ElapsedMillis: 3000, Settled: true}, route
}
