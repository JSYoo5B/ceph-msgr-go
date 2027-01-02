package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// Shard-local PG-log control for a successful COPY_FROM2 into an optimized
// erasure-coded pool. The live `pg <pgid> log` command of the pinned source
// (Ceph v20.2.4, src/osd/OSD.cc:2775-2825) is answered by the primary alone.
// The primary of an EC write hands its log entries to the other shards
// inside the sub-write it builds for each of them, and each receiver passes
// them to its own log (src/osd/ECBackend.cc:424-443); the primary may leave a
// shard out before building that sub-write (src/osd/ECCommon.cc:812-889).
// What each acting shard holds is therefore read from that shard's own
// store. These consumer helpers are test-only and nothing is exported.

// shardHistoryShard is one acting shard's part of the fail-closed receipt of
// tools/osd_shard_history_oracle.py: the attribution of its private store
// copy and where the requested identities occur in that copy's own log.
type shardHistoryShard struct {
	Index int    `json:"index"`
	OSD   int32  `json:"osd"`
	SPG   string `json:"spg"`
	// Absent: the position is empty in a degraded erasure-coded acting
	// vector; nothing was copied or read for it, unless Lost.
	Absent bool `json:"absent"`
	// Lost: OSD is the stopped lost OSD read at that empty position.
	Lost              bool     `json:"lost"`
	Whoami            string   `json:"whoami"`
	PausedMillis      int64    `json:"paused_ms"`
	ArchiveBytes      int64    `json:"store_archive_bytes"`
	Complete          bool     `json:"complete"`
	Failures          []string `json:"failures"`
	Bytes             int      `json:"bytes"`
	LimitBytes        int      `json:"limit_bytes"`
	SHA256            string   `json:"sha256"`
	Raw               string   `json:"raw"`
	Head              string   `json:"head"`
	Tail              string   `json:"tail"`
	LastUpdate        string   `json:"last_update"`
	LastComplete      string   `json:"last_complete"`
	LogEntries        int      `json:"log_entries"`
	DupEntries        int      `json:"dup_entries"`
	ExtraReqidEntries int      `json:"extra_reqid_entries"`
	MissingEntries    int      `json:"missing_entries"`
	// LastEntry is the version of the log's last entry. HeadPastEntries says
	// that the head is newer than it: the one shape the oracle admits for a
	// nonprimary shard whose own info records the partial-write range between
	// the two.
	LastEntry       string `json:"last_entry"`
	HeadPastEntries bool   `json:"head_past_entries"`
	// The info dump with the shard ID it names, every ordinary entry's
	// version and named shards, and the info's partial-write records.
	Shard              *int                `json:"shard"`
	InfoBytes          int                 `json:"info_bytes"`
	InfoSHA256         string              `json:"info_sha256"`
	InfoRaw            string              `json:"info_raw"`
	Entries            []shardLogEntry     `json:"entries"`
	PartialWrites      []shardPartialWrite `json:"partial_writes_last_complete"`
	PartialWritesEpoch uint32              `json:"partial_writes_last_complete_epoch"`
	Targets            []struct {
		Reqid     string              `json:"reqid"`
		Locations []pgHistoryLocation `json:"locations"`
	} `json:"targets"`
}

// shardHistorySnapshot is the receipt over every index of the acting vector,
// bracketed by the native placement before the first copy and after the last
// offline dump.
type shardHistorySnapshot struct {
	Complete           bool                `json:"complete"`
	Failures           []string            `json:"failures"`
	Before             osdFixtureOracle    `json:"before"`
	After              osdFixtureOracle    `json:"after"`
	PGID               string              `json:"pgid"`
	Acting             []int32             `json:"acting"`
	AllActingShards    bool                `json:"all_acting_shards"`
	AbsentShards       []int               `json:"absent_shards"`
	AbsenceEstablished bool                `json:"absence_established"`
	Shards             []shardHistoryShard `json:"shards"`
	// NonprimaryShards are the pool's native nonprimary shard IDs as the
	// oracle read them: the only shards it lets show HeadPastEntries.
	NonprimaryShards []int `json:"nonprimary_shards"`
	// LostOSD is the stopped OSD read at the one empty position, if any.
	LostOSD *int32 `json:"lost_osd"`
	// IntervalSince is the start of the interval that the witness after the
	// capture showed holding (shardHistoryAttributed); the oracle does not
	// set it.
	IntervalSince uint32 `json:"-"`
}

// shardHistoryAttributed judges one observation of the PG taken after a
// shard-history capture: nil when the interval of route, the placement the
// requests were judged on, still holds (copyIntervalHeld). The brackets
// compare the placement alone and may sit at a newer epoch than route's,
// and a repeer into a new interval keeps every field they compare. An
// interval start only grows, so a held interval after the capture covers
// the capture and every request since route was judged.
//
// A verdict on the interval is reached only from an observation that can
// carry one, so the checks run in this order and the first that fails
// decides:
//  1. two identical placement records around the query;
//  2. records at an epoch not before the capture's second bracket nor
//     route's epoch: an older record predates what it is to attribute;
//  3. records of route's own object (a placement record names its object,
//     so another object of the same PG would compare as another placement);
//  4. a complete query reply from a primary whose map is not behind the
//     records.
//
// Each of these failures is a plain error that says nothing about the
// interval, and the caller observes again. Only an observation that passes
// them all can wrap errCopyIntervalChanged (another placement, spg, set or
// interval start), which is final.
func shardHistoryAttributed(s shardHistorySnapshot, o copyIntervalObservation, route osdFixtureOracle) error {
	if o.Before == nil || o.After == nil || !reflect.DeepEqual(o.Before, o.After) {
		return fmt.Errorf("the placement records around the query differ or are missing: %s", o.PlacementFailure)
	}
	if floor := max(s.After.Epoch, route.Epoch); o.Before.Epoch < floor {
		return fmt.Errorf("the observation at epoch %d precedes the capture's second bracket at epoch %d or the route's epoch %d", o.Before.Epoch, s.After.Epoch, route.Epoch)
	}
	if o.Before.Name != route.Name || o.Before.Namespace != route.Namespace {
		return fmt.Errorf("the observation is of object %q in namespace %q, not of the route's %q in %q", o.Before.Name, o.Before.Namespace, route.Name, route.Namespace)
	}
	if q := o.Query; q == nil || o.Code == nil || *o.Code != 0 || o.QueryFailure != "" {
		return fmt.Errorf("no complete pg query reply: %s", o.QueryFailure)
	} else if q.Epoch < o.Before.Epoch {
		return fmt.Errorf("the primary is at map epoch %d, behind the placement's epoch %d", q.Epoch, o.Before.Epoch)
	}
	return copyIntervalHeld(o, route)
}

// shardHistoryObservations and shardHistoryPause bound the observations
// that attribute one capture.
const (
	shardHistoryObservations = 30
	shardHistoryPause        = time.Second
)

// shardHistoryAwaitAttributed takes observations after a capture, at most
// attempts, pausing between them, until one is complete, and judges it
// (shardHistoryAttributed). It returns that observation and its number. A
// changed interval is final and ends the observations at once; an error
// without errCopyIntervalChanged means no complete observation was taken.
func shardHistoryAwaitAttributed(observe func() copyIntervalObservation, s shardHistorySnapshot, route osdFixtureOracle, attempts int, pause func()) (copyIntervalObservation, int, error) {
	err := errors.New("no observation")
	for attempt := 1; attempt <= attempts; attempt++ {
		o := observe()
		if err = shardHistoryAttributed(s, o, route); err == nil || errors.Is(err, errCopyIntervalChanged) {
			return o, attempt, err
		}
		if attempt < attempts {
			pause()
		}
	}
	return copyIntervalObservation{}, attempts, fmt.Errorf("no complete observation within %d: %w", attempts, err)
}

// checkShardHistory requires a complete receipt whose brackets are identical
// and equal the placement the requests used, with one attributed and
// complete shard for every index of that acting vector. An index that is
// empty (crushItemNone) in a degraded erasure-coded acting vector must be
// reported absent, with nothing read, and the receipt must then not claim
// every acting shard; no other index may be absent. It rechecks each
// dump's length and digest and counts every exact quoted identity
// independently of the Python parser. Every log must end at its head, except
// on the shards listed in past: those may show a head newer than their last
// entry, and the oracle must then have admitted that shape for exactly these
// shards as the pool's nonprimary shards.
func checkShardHistory(s shardHistorySnapshot, route osdFixtureOracle, targets []pgHistoryTarget, past []int) error {
	return checkShardHistoryLost(s, route, targets, past, -1)
}

// checkShardHistoryLost is checkShardHistory with lost, unless negative, the
// stopped OSD that the capture read at the one empty position of route's
// acting vector: that position must be reported absent and lost, attributed
// to lost and checked like a present shard (it is the lost OSD's own store,
// not an acting member).
func checkShardHistoryLost(s shardHistorySnapshot, route osdFixtureOracle, targets []pgHistoryTarget, past []int, lost int32) error {
	if !s.Complete || len(s.Failures) != 0 {
		return fmt.Errorf("shard-history receipt is incomplete: %q", s.Failures)
	}
	var absent []int
	for i, osdID := range route.Acting {
		if osdID == crushItemNone {
			absent = append(absent, i)
		}
	}
	if s.AllActingShards != (len(absent) == 0) || !slices.Equal(s.AbsentShards, absent) || s.AbsenceEstablished {
		return fmt.Errorf("shard-history receipt scope differs: all acting shards %t, absent %v (want %v)", s.AllActingShards, s.AbsentShards, absent)
	}
	if lost >= 0 && (len(absent) != 1 || s.LostOSD == nil || *s.LostOSD != lost) || lost < 0 && s.LostOSD != nil {
		return fmt.Errorf("shard-history receipt read lost OSD %v at absent positions %v; want osd.%d", s.LostOSD, absent, lost)
	}
	if !reflect.DeepEqual(s.Before, s.After) {
		return fmt.Errorf("placement changed between the brackets: before %+v after %+v", s.Before, s.After)
	}
	if past != nil && !slices.Equal(s.NonprimaryShards, past) {
		return fmt.Errorf("the oracle read nonprimary shards %v; the caller admits a head past the last entry on %v", s.NonprimaryShards, past)
	}
	if b := s.Before; b.ID != route.ID || b.PrimaryID != route.PrimaryID || !slices.Equal(b.Acting, route.Acting) || !slices.Equal(b.Up, route.Up) ||
		b.PGID != route.PGID || b.Shard != route.Shard || b.PGTemp != route.PGTemp || b.Address != route.Address || b.Epoch < route.Epoch {
		return fmt.Errorf("brackets differ from the placement the requests used: %+v vs %+v", b, route)
	}
	if s.PGID != route.PGID || !slices.Equal(s.Acting, route.Acting) || len(s.Shards) != len(route.Acting) || len(route.Acting) == 0 {
		return fmt.Errorf("receipt covers pg %s acting %v with %d shards; the requests used pg %s acting %v", s.PGID, s.Acting, len(s.Shards), route.PGID, route.Acting)
	}
	for i, shard := range s.Shards {
		osdID := route.Acting[i]
		if shard.Absent != (osdID == crushItemNone) || shard.Lost != (osdID == crushItemNone && lost >= 0) {
			return fmt.Errorf("shard %d of osd.%d is reported absent %t, lost %t", i, osdID, shard.Absent, shard.Lost)
		}
		if shard.Absent && !shard.Lost {
			if !shard.Complete || len(shard.Failures) != 0 || shard.Index != i || shard.OSD != osdID || shard.SPG != route.PGID+"s"+strconv.Itoa(i) ||
				shard.Raw != "" || shard.Whoami != "" || len(shard.Targets) != 0 {
				return fmt.Errorf("the empty position %d has a capture: %+v", i, shard)
			}
			continue
		}
		if shard.Lost {
			osdID = lost
		}
		if !shard.Complete || len(shard.Failures) != 0 {
			return fmt.Errorf("shard %d is incomplete: %q", i, shard.Failures)
		}
		if shard.Index != i || shard.OSD != osdID || shard.SPG != route.PGID+"s"+strconv.Itoa(i) || shard.Whoami != strconv.Itoa(int(osdID)) {
			return fmt.Errorf("shard %d is attributed to index %d, osd.%d, %s, whoami %q; want osd.%d", i, shard.Index, shard.OSD, shard.SPG, shard.Whoami, osdID)
		}
		if shard.MissingEntries != 0 || shard.LastUpdate != shard.Head || shard.LastComplete != shard.Head || shard.Head == "" {
			return fmt.Errorf("shard %d is not complete at its head: head %s last_update %s last_complete %s, %d missing", i, shard.Head, shard.LastUpdate, shard.LastComplete, shard.MissingEntries)
		}
		if shard.LastEntry == "" || shard.HeadPastEntries != (shard.LastEntry != shard.Head) || shard.HeadPastEntries && !slices.Contains(past, i) {
			return fmt.Errorf("shard %d: log head %s, last entry %q, head past entries %t; admitted on shards %v only", i, shard.Head, shard.LastEntry, shard.HeadPastEntries, past)
		}
		raw, err := base64.StdEncoding.DecodeString(shard.Raw)
		digest := sha256.Sum256(raw)
		if err != nil || len(raw) == 0 || len(raw) != shard.Bytes || shard.Bytes > shard.LimitBytes || hex.EncodeToString(digest[:]) != shard.SHA256 {
			return fmt.Errorf("shard %d raw bytes differ from their receipt: %v, %d of %d bytes", i, err, len(raw), shard.Bytes)
		}
		if len(shard.Targets) != len(targets) {
			return fmt.Errorf("shard %d reports %d identities; %d were requested", i, len(shard.Targets), len(targets))
		}
		for j, target := range targets {
			if shard.Targets[j].Reqid != target.String() {
				return fmt.Errorf("shard %d target order differs: %s vs %s", i, shard.Targets[j].Reqid, target)
			}
			if n := bytes.Count(raw, []byte(`"reqid":"`+target.String()+`"`)); n != len(shard.Targets[j].Locations) {
				return fmt.Errorf("shard %d: parser found %d positions of %s; the raw dump holds %d", i, len(shard.Targets[j].Locations), target, n)
			}
		}
	}
	return nil
}

// copyFromShardHistory is what one acting shard's own log shows for the
// copy. Neither missing state says that anything was evicted or trimmed.
type copyFromShardHistory struct {
	// Parent: the destination entry at the copy's replay version, carrying
	// the copy's own identity.
	Parent bool
	// Extra: the source write's identity with its user version as the first
	// extra request ID of that entry. It cannot be true without Parent.
	Extra bool
}

func (h copyFromShardHistory) String() string {
	switch {
	case !h.Parent:
		return "parent entry missing"
	case !h.Extra:
		return "parent entry present, extra request ID missing"
	}
	return "parent entry present, extra request ID present"
}

// copyFromShardObservation classifies the positions of the copy's identity
// and of the source write's identity in one shard's log. A missing parent and
// a present parent without the source identity are distinct observations.
// Every other shape contradicts the single acknowledged copy and is refused:
// a parent that is not the one successful want.op of the destination head at
// the copy's replay version, or a source identity anywhere but on that
// parent as its first extra request ID with the source user version.
func copyFromShardObservation(copyKey, sourceKey []pgHistoryLocation, want copyFromHistoryWant) (copyFromShardHistory, error) {
	if len(copyKey) == 0 {
		if len(sourceKey) != 0 {
			return copyFromShardHistory{}, fmt.Errorf("the source write's identity occurs without the copy's entry: %+v", sourceKey)
		}
		return copyFromShardHistory{}, nil
	}
	if len(copyKey) != 1 {
		return copyFromShardHistory{}, fmt.Errorf("the copy's identity occurs %d times; want one ordinary entry: %+v", len(copyKey), copyKey)
	}
	entry := copyKey[0]
	if entry.Tier != "log" || entry.ExtraIndex != nil || entry.Op != want.op || entry.ReturnCode == nil || *entry.ReturnCode != 0 ||
		entry.Object != want.object || entry.Version != want.version {
		return copyFromShardHistory{}, fmt.Errorf("the copy's identity is not the successful %s of %s at %s: %+v", want.op, want.object, want.version, entry)
	}
	if len(sourceKey) == 0 {
		return copyFromShardHistory{Parent: true}, nil
	}
	if err := copyFromDestinationBinding(copyKey, sourceKey, want); err != nil {
		return copyFromShardHistory{}, err
	}
	return copyFromShardHistory{Parent: true, Extra: true}, nil
}

// shardPGHistory brackets and judges one shard-local capture of the PG that
// holds an object of the owned pool in slot. The oracle stores the first
// placement, the fixture copies and reads every acting shard's store under
// it, and the oracle reads the placement again. A read-only copyinterval
// observation of route's own object after the capture must then show the
// interval in which route was judged still holding (shardHistoryAttributed);
// route may name another object of the same PG than object. A changed
// interval fails the capture as unattributed before any verdict on its
// content. It establishes where the identities occur in each shard's own
// log, never absence. past lists the shards whose log head may be newer
// than their last entry; nil admits none.
func shardPGHistory(t *testing.T, ctx context.Context, slot int, object string, route osdFixtureOracle, targets []pgHistoryTarget, past []int) shardHistorySnapshot {
	t.Helper()
	return shardPGHistoryLost(t, ctx, slot, object, route, targets, past, -1)
}

// shardPGHistoryLost is shardPGHistory that, with lost not negative, also
// reads the store of lost, a stopped OSD that held the one empty position
// of route's degraded acting vector, at that position
// (checkShardHistoryLost).
func shardPGHistoryLost(t *testing.T, ctx context.Context, slot int, object string, route osdFixtureOracle, targets []pgHistoryTarget, past []int, lost int32) shardHistorySnapshot {
	t.Helper()
	first := nativePool(t, ctx, "shardhistory", map[string]any{"phase": "before", "slot": slot, "object": object}).Placement
	if first.PGID != route.PGID || !slices.Equal(first.Acting, route.Acting) || first.PrimaryID != route.PrimaryID {
		t.Fatalf("placement moved before the shard capture: %+v vs %+v", first, route)
	}
	var args []string
	after := map[string]any{"phase": "after", "slot": slot, "object": object, "targets": targets}
	if lost >= 0 {
		args = append(args, strconv.Itoa(int(lost)))
		after["lost_osd"] = lost
	}
	if err := testcluster.RequestControl(ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "capture-osd-shard-history", "osd-shard-history", args...); err != nil {
		t.Fatal("shard-history capture:", err)
	}
	s := nativePool(t, ctx, "shardhistory", after).ShardHistory
	for _, shard := range s.Shards {
		raw, _ := base64.StdEncoding.DecodeString(shard.Raw)
		t.Logf("shard copy %s of osd.%d (whoami %q, paused %d ms, %d archive bytes): complete=%t %q, %d bytes sha256 %s, head %s tail %s last entry %s, %d log entries, %d extra reqids, %d dups, %d missing",
			shard.SPG, shard.OSD, shard.Whoami, shard.PausedMillis, shard.ArchiveBytes, shard.Complete, shard.Failures, shard.Bytes, shard.SHA256,
			shard.Head, shard.Tail, shard.LastEntry, shard.LogEntries, shard.ExtraReqidEntries, shard.DupEntries, shard.MissingEntries)
		if len(raw) != 0 && len(raw) <= 16<<10 {
			t.Logf("complete offline log dump of %s: %s", shard.SPG, raw)
		}
	}
	content := checkShardHistoryLost(s, route, targets, past, lost)
	o, n, err := shardHistoryAwaitAttributed(func() copyIntervalObservation { return copyInterval(t, ctx, slot, route.Name) }, s, route, shardHistoryObservations,
		func() { time.Sleep(shardHistoryPause) })
	verdict := "accepted"
	if content != nil {
		verdict = content.Error()
	}
	if errors.Is(err, errCopyIntervalChanged) {
		t.Fatalf("shard-history capture: unattributed, the interval of osd.%d shard %d at epoch %d changed by the observation after the capture (observation %d): %v; the receipt alone was %s",
			route.ID, route.Shard, route.Epoch, n, err, verdict)
	}
	if err != nil {
		t.Fatalf("shard-history capture: no complete observation of the interval of osd.%d shard %d at epoch %d after the capture: %v; the receipt alone was %s",
			route.ID, route.Shard, route.Epoch, err, verdict)
	}
	if content != nil {
		t.Fatal(content)
	}
	s.IntervalSince = o.Query.SameIntervalSince
	t.Logf("shard-history brackets: epoch %d pg %s up %v acting %v primary osd.%d shard %d; the interval since epoch %d held through the capture (observation %d at epoch %d, route epoch %d)",
		s.Before.Epoch, s.PGID, s.Before.Up, s.Acting, s.Before.PrimaryID, s.Before.Shard, s.IntervalSince, n, o.Before.Epoch, route.Epoch)
	return s
}

// erasureCopyFromHistoryScenario: the Go client writes a fresh source head
// once in an owned replicated pool and copies it once, pinned to that
// write's user version, to a fresh head of an owned optimized isa pool. The
// destination's live primary must bind the copy to the source write exactly
// as in the replicated control.
// Then every acting shard's store is copied while its container is paused
// and read offline, between two identical native placement records, and a
// read-only observation of the PG afterwards must show the interval the copy
// was sent in still holding (shardPGHistory). Each copy must be attributed to its acting index and complete, and must hold
// the copy's entry with the source write's identity, because this copy
// creates the head on every shard. This is a positive control: it stops
// before any trimming or resubmission and claims nothing about absence,
// eviction or replay. Not exercised: the duplicate tier (nothing is trimmed),
// more than one transferred identity, COPY_FROM, an EC source, and degraded,
// remapped or pg_temp PGs.
func erasureCopyFromHistoryScenario(t *testing.T, width erasureWidth) {
	if !nativeProfile().blueStore(width.topology) {
		t.Skipf("%s with overwrites needs the BlueStore OSD topology %q", width, width.topology)
	}
	if os.Getenv("CEPH_MSGR_NATIVE_SHARD_HISTORY") != "1" {
		t.Skip("requires the fixture-selected exclusive shard-history capture marker")
	}
	hash := isReplicatedPGFixtureProfile()
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 420*time.Second)
	defer cancel()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		r := nativePool(t, cleanup, "cleanup", nil)
		if !r.PoolsRemoved {
			t.Error("owned pools were not removed")
		}
		if slices.Contains(r.ECProfilesRemaining, width.profile) {
			t.Error("owned erasure-code profile was not removed", width.profile)
		}
	})
	pg := 1
	if hash {
		pg = 8
	}
	const (
		sourceSlot, destinationSlot = 1, 2
		source                      = "ec-copy-history-source"
		destination                 = "ec-copy-history-destination"
		writeIncarnation            = 7
		copyIncarnation             = 9
	)
	replicated := nativePool(t, ctx, "create", map[string]any{"slot": sourceSlot, "pg_num": pg, "size": base.Replicas, "min_size": base.MinSize, "hashpspool": hash})
	if replicated.PoolID <= 0 || replicated.PoolID == base.Pool || replicated.PoolType != 1 {
		t.Fatal("owned source pool is not a separate replicated pool", replicated.PoolID, replicated.PoolType)
	}
	created := nativePool(t, ctx, "create", map[string]any{"slot": destinationSlot, "pg_num": pg, "hashpspool": hash, "erasure": true, "width": width.name, "optimized": true, "plugin": "isa"})
	if created.PoolType != 3 || !created.ECOptimized || created.Width != width.name || created.ErasureCodeProfile != width.profile || created.PoolID == replicated.PoolID {
		t.Fatal("destination pool is not the requested erasure-coded shape", created.PoolType, created.ECOptimized, created.Width, created.ErasureCodeProfile)
	}
	facts := erasurePoolMapFacts(t, ctx, c, created, width, true)

	if poolObserve(t, ctx, sourceSlot, source, "", "").Code != -2 || poolObserve(t, ctx, destinationSlot, destination, "", "").Code != -2 {
		t.Fatal("source or destination head already exists")
	}
	sourceRoute, destinationRoute := poolPlace(t, ctx, sourceSlot, source, ""), poolPlace(t, ctx, destinationSlot, destination, "")
	if sourceRoute.Pool != replicated.PoolID || sourceRoute.PoolType != 1 || destinationRoute.Pool != created.PoolID || sourceRoute.PGID == destinationRoute.PGID {
		t.Fatal("source and destination are not in their owned pools", sourceRoute.PGID, destinationRoute.PGID)
	}
	facts.checkPlacement(t, destinationRoute)
	connections := map[int32]*osd.Connection{}
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	gid := c.Snapshot().GlobalID
	// send issues one Go request exactly once under its own incarnation.
	send := func(label string, route osdFixtureOracle, incarnation uint32, seconds uint32, ops ...osd.Operation) osd.Reply {
		t.Helper()
		if connections[route.ID] == nil {
			connections[route.ID] = mutationConnection(t, c, ctx, route)
		}
		message := profileRequest(route, ops...)
		message.ClientIncarnation = incarnation
		message.ModificationTime = osd.Time{Seconds: seconds}
		reply, err := connections[route.ID].Request(ctx, message)
		if err != nil || reply.Code != 0 || reply.Flags&cephosd.FlagOnDisk == 0 {
			t.Fatalf("%s: err=%v code=%d flags=%#x; not resent", label, err, reply.Code, reply.Flags)
		}
		if reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.Submission.GlobalID != gid || reply.Submission.ClientIncarnation != incarnation ||
			reply.Submission.Attempt != 0 || reply.RetryAttempt != 0 || reply.Object != route.Name || reply.PG.Pool != uint64(route.Pool) || len(reply.Operations) != len(ops) {
			t.Fatal("reply identity differs from its submission", label, reply.Transaction, reply.Submission)
		}
		return reply
	}

	data := []byte("ec-copy-history\x00\xff source bytes 0123456789")
	attrName, attrValue := "ec-copy-history-attr", []byte{0xff, 0, 'H'}
	written := send("source write", sourceRoute, writeIncarnation, 1700009000,
		osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: data},
		osd.Operation{Code: osd.SetXattr, Xattr: osd.XattrInput{Name: attrName}, Data: attrValue})
	nativeSource := poolObserve(t, ctx, sourceSlot, source, "", "")
	if nativeSource.Code != 0 || !bytes.Equal(nativeSource.Data, data) || xattrInventory(nativeSource)[attrName] != string(attrValue) || nativeSource.Version != written.UserVersion || written.UserVersion == 0 {
		t.Fatal("native source differs from the one Go write", nativeSource.Code, nativeSource.Version, written.UserVersion)
	}
	copied := send("version-pinned COPY_FROM2", destinationRoute, copyIncarnation, 1700009001,
		osd.Operation{Code: osd.CopyFrom2, CopyFrom: osd.CopyFromInput{SourcePool: replicated.PoolID, SourceName: source, SourceVersion: written.UserVersion}})
	if got := copied.Operations[0]; got.Result != 0 || got.CopyFromVersion != written.UserVersion || got.PayloadLength != 0 {
		t.Fatal("copy operation result differs", got.Result, got.CopyFromVersion, got.PayloadLength)
	}
	// Independent native readback: the erasure-coded destination holds the
	// source's bytes and xattr at the copy reply's user version; the source
	// did not change.
	nativeDestination := poolObserve(t, ctx, destinationSlot, destination, "", "")
	if nativeDestination.Code != 0 || !bytes.Equal(nativeDestination.Data, data) || !reflect.DeepEqual(xattrInventory(nativeDestination), xattrInventory(nativeSource)) || nativeDestination.Version != copied.UserVersion {
		t.Fatalf("native destination differs from the source: code=%d data=%x attrs=%v version=%d reply=%d",
			nativeDestination.Code, nativeDestination.Data, xattrInventory(nativeDestination), nativeDestination.Version, copied.UserVersion)
	}
	if after := poolObserve(t, ctx, sourceSlot, source, "", ""); after.Version != nativeSource.Version || !bytes.Equal(after.Data, data) {
		t.Fatal("copy altered the source")
	}

	sourceKey := pgHistoryTarget{Type: "client", Num: gid, Inc: writeIncarnation, TID: written.Transaction}
	copyKey := pgHistoryTarget{Type: "client", Num: gid, Inc: copyIncarnation, TID: copied.Transaction}
	if sourceKey == copyKey || written.Transaction == copied.Transaction {
		t.Fatal("write and copy identities are not distinct", sourceKey, copyKey)
	}
	// Near misses: each request's real TID under the other request's
	// incarnation, then one changed field of the source write's key.
	misses := []pgHistoryTarget{
		{Type: "client", Num: gid, Inc: writeIncarnation, TID: copied.Transaction},
		{Type: "client", Num: gid, Inc: copyIncarnation, TID: written.Transaction},
		{Type: "client", Num: gid, Inc: writeIncarnation + 1, TID: written.Transaction},
		{Type: "client", Num: gid + 1, Inc: writeIncarnation, TID: written.Transaction},
		{Type: "osd", Num: gid, Inc: writeIncarnation, TID: written.Transaction},
		{Type: "client", Num: gid, Inc: writeIncarnation, TID: written.Transaction + 1<<20},
	}
	targets := append([]pgHistoryTarget{copyKey, sourceKey}, misses...)
	version := func(reply osd.Reply) string {
		return fmt.Sprintf("%d'%d", reply.ReplayVersion.Epoch, reply.ReplayVersion.Version)
	}
	want := copyFromHistoryWant{op: "modify", object: hobjectHead(destinationRoute), version: version(copied), sourceUserVersion: written.UserVersion}

	// The live primary first: the destination entry binds the source write
	// to the committed copy, as on a replicated destination.
	primary := primaryPGHistory(t, ctx, destinationSlot, destination, targets)
	requirePGHistoryOnRoute(t, primary, destinationRoute)
	if err := copyFromDestinationBinding(primary.Targets[0].Locations, primary.Targets[1].Locations, want); err != nil {
		t.Fatalf("destination primary's PG log does not bind the copy to the source write: %v", err)
	}
	if primary.ExtraReqidEntries != 1 {
		t.Fatalf("destination primary holds %d extra request IDs; the one source write gives one", primary.ExtraReqidEntries)
	}
	for i := range misses {
		if got := primary.Targets[2+i]; len(got.Locations) != 0 {
			t.Fatalf("near-miss identity %s matched on the primary: %+v", got.Reqid, got.Locations)
		}
	}

	// Then every acting shard's own store, with no further subject request.
	shards := shardPGHistory(t, ctx, destinationSlot, destination, destinationRoute, targets, nil)
	if shards.Before.Epoch != primary.After.Epoch {
		t.Fatalf("map epoch moved from %d to %d between the primary snapshot and the shard capture", primary.After.Epoch, shards.Before.Epoch)
	}
	for i, shard := range shards.Shards {
		for j := range misses {
			if got := shard.Targets[2+j]; len(got.Locations) != 0 {
				t.Fatalf("near-miss identity %s matched on shard %s: %+v", got.Reqid, shard.SPG, got.Locations)
			}
		}
		observed, err := copyFromShardObservation(shard.Targets[0].Locations, shard.Targets[1].Locations, want)
		if err != nil {
			t.Fatalf("shard %s (osd.%d) contradicts the one acknowledged copy: %v", shard.SPG, shard.OSD, err)
		}
		t.Logf("shard %s (osd.%d): %s; copy %s at %s, source %s user version %d; %d extra request IDs, %d duplicates",
			shard.SPG, shard.OSD, observed, copyKey, want.version, sourceKey, written.UserVersion, shard.ExtraReqidEntries, shard.DupEntries)
		// A fresh head is created on every shard (pinned
		// src/osd/ECTransaction.cc:390-407 and :597-600 mark all shards
		// written), so no shard's transaction is empty and the primary leaves
		// none out. A partial overwrite could; it is not exercised here.
		if !observed.Parent || !observed.Extra {
			t.Fatalf("shard %s (osd.%d) of the fresh destination head: %s; this copy created the head on every shard", shard.SPG, shard.OSD, observed)
		}
		if shard.ExtraReqidEntries != 1 || shard.DupEntries != 0 {
			t.Fatalf("shard %s holds %d extra request IDs and %d duplicates; the one source write gives one and nothing was trimmed", shard.SPG, shard.ExtraReqidEntries, shard.DupEntries)
		}
		if i == int(destinationRoute.Shard) {
			// The primary's offline copy must repeat its live answer.
			if shard.OSD != primary.OSD || shard.Head != primary.Head || shard.Tail != primary.Tail || shard.LogEntries != primary.LogEntries ||
				shard.ExtraReqidEntries != primary.ExtraReqidEntries || shard.DupEntries != primary.DupEntries || !reflect.DeepEqual(shard.Targets, primary.Targets) {
				t.Fatalf("the primary's store copy %s differs from its live PG log: %+v vs live head %s tail %s", shard.SPG, shard.Targets, primary.Head, primary.Tail)
			}
		}
	}
}

// TestCephOSDErasureOptimizedK2M2CopyFromHistoryIntegration is erasureCopyFromHistoryScenario on optimized isa
// k=2,m=2 (four OSDs).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK2M2CopyFromHistoryIntegration(t *testing.T) {
	erasureCopyFromHistoryScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1CopyFromHistoryIntegration is erasureCopyFromHistoryScenario on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK3M1CopyFromHistoryIntegration(t *testing.T) {
	erasureCopyFromHistoryScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2CopyFromHistoryIntegration is erasureCopyFromHistoryScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-shard-history
//scenario:covers CLIENT to OSD
func TestCephOSDErasureOptimizedK4M2CopyFromHistoryIntegration(t *testing.T) {
	erasureCopyFromHistoryScenario(t, erasureK4M2)
}
