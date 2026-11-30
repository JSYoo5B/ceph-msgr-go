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
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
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
	for i, osd := range route.Acting {
		if osd == crushItemNone {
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
		osd := route.Acting[i]
		if shard.Absent != (osd == crushItemNone) || shard.Lost != (osd == crushItemNone && lost >= 0) {
			return fmt.Errorf("shard %d of osd.%d is reported absent %t, lost %t", i, osd, shard.Absent, shard.Lost)
		}
		if shard.Absent && !shard.Lost {
			if !shard.Complete || len(shard.Failures) != 0 || shard.Index != i || shard.OSD != osd || shard.SPG != route.PGID+"s"+strconv.Itoa(i) ||
				shard.Raw != "" || shard.Whoami != "" || len(shard.Targets) != 0 {
				return fmt.Errorf("the empty position %d has a capture: %+v", i, shard)
			}
			continue
		}
		if shard.Lost {
			osd = lost
		}
		if !shard.Complete || len(shard.Failures) != 0 {
			return fmt.Errorf("shard %d is incomplete: %q", i, shard.Failures)
		}
		if shard.Index != i || shard.OSD != osd || shard.SPG != route.PGID+"s"+strconv.Itoa(i) || shard.Whoami != strconv.Itoa(int(osd)) {
			return fmt.Errorf("shard %d is attributed to index %d, osd.%d, %s, whoami %q; want osd.%d", i, shard.Index, shard.OSD, shard.SPG, shard.Whoami, osd)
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
// a parent that is not the one successful modify of the destination head at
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
	if entry.Tier != "log" || entry.ExtraIndex != nil || entry.Op != "modify" || entry.ReturnCode == nil || *entry.ReturnCode != 0 ||
		entry.Object != want.object || entry.Version != want.version {
		return copyFromShardHistory{}, fmt.Errorf("the copy's identity is not the successful modify of %s at %s: %+v", want.object, want.version, entry)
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
	if os.Getenv("CEPH_MSGR_TEST_OSD_REPLICAS") != width.topology || os.Getenv("CEPH_MSGR_TEST_OSD_STORE") != "bluestore" {
		t.Skipf("%s with overwrites needs the BlueStore OSD topology %q", width, width.topology)
	}
	if os.Getenv("CEPH_MSGR_NATIVE_SHARD_HISTORY") != "1" {
		t.Skip("requires the fixture-selected exclusive shard-history capture marker")
	}
	fixture, request, hash := osdFixture, osdObjectRequest, false
	if isReplicatedPGFixtureProfile() {
		fixture, request, hash = replicatedPGFixture, replicatedPGRequest, true
	}
	c, _, base, _ := fixture(t)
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
	connections := map[int32]*cephmsgr.OSDConnection{}
	defer func() {
		for _, connection := range connections {
			connection.Close()
		}
	}()
	gid := c.Snapshot().GlobalID
	// send issues one Go request exactly once under its own incarnation.
	send := func(label string, route osdFixtureOracle, incarnation uint32, seconds uint32, ops ...cephmsgr.OSDOperation) cephmsgr.OSDReply {
		t.Helper()
		if connections[route.ID] == nil {
			connections[route.ID] = mutationConnection(t, c, ctx, route)
		}
		message := request(route, ops...)
		message.ClientIncarnation = incarnation
		message.ModificationTime = cephmsgr.OSDTime{Seconds: seconds}
		reply, err := connections[route.ID].Request(ctx, message)
		if err != nil || reply.Code != 0 || reply.Flags&cephmsgr.OSDReplyOnDisk == 0 {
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
		cephmsgr.OSDOperation{Code: cephmsgr.OSDWriteFull, Length: uint64(len(data)), Data: data},
		cephmsgr.OSDOperation{Code: cephmsgr.OSDSetXattr, Xattr: cephmsgr.OSDXattrInput{Name: attrName}, Data: attrValue})
	nativeSource := poolObserve(t, ctx, sourceSlot, source, "", "")
	if nativeSource.Code != 0 || !bytes.Equal(nativeSource.Data, data) || attrNames(nativeSource)[attrName] != string(attrValue) || nativeSource.Version != written.UserVersion || written.UserVersion == 0 {
		t.Fatal("native source differs from the one Go write", nativeSource.Code, nativeSource.Version, written.UserVersion)
	}
	copied := send("version-pinned COPY_FROM2", destinationRoute, copyIncarnation, 1700009001,
		cephmsgr.OSDOperation{Code: cephmsgr.OSDCopyFrom2, CopyFrom: cephmsgr.OSDCopyFromInput{SourcePool: replicated.PoolID, SourceName: source, SourceVersion: written.UserVersion}})
	if got := copied.Operations[0]; got.Result != 0 || got.CopyFromVersion != written.UserVersion || got.PayloadLength != 0 {
		t.Fatal("copy operation result differs", got.Result, got.CopyFromVersion, got.PayloadLength)
	}
	// Independent native readback: the erasure-coded destination holds the
	// source's bytes and xattr at the copy reply's user version; the source
	// did not change.
	nativeDestination := poolObserve(t, ctx, destinationSlot, destination, "", "")
	if nativeDestination.Code != 0 || !bytes.Equal(nativeDestination.Data, data) || !reflect.DeepEqual(attrNames(nativeDestination), attrNames(nativeSource)) || nativeDestination.Version != copied.UserVersion {
		t.Fatalf("native destination differs from the source: code=%d data=%x attrs=%v version=%d reply=%d",
			nativeDestination.Code, nativeDestination.Data, attrNames(nativeDestination), nativeDestination.Version, copied.UserVersion)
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
	version := func(reply cephmsgr.OSDReply) string {
		return fmt.Sprintf("%d'%d", reply.ReplayVersion.Epoch, reply.ReplayVersion.Version)
	}
	want := copyFromHistoryWant{object: hobjectHead(destinationRoute), version: version(copied), sourceUserVersion: written.UserVersion}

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
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-4.osd-profile-replicated-pg-v8.t-osderasureoptimizedk2m2copyfromhistory key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
//fixture:isolated pauses each acting OSD for a store copy; no wait for every PG clean without pg_temp afterwards
func TestCephOSDErasureOptimizedK2M2CopyFromHistoryIntegration(t *testing.T) {
	erasureCopyFromHistoryScenario(t, erasureK2M2)
}

// TestCephOSDErasureOptimizedK3M1CopyFromHistoryIntegration is erasureCopyFromHistoryScenario on optimized isa
// k=3,m=1 (four OSDs; nonprimary shards {1,2}).
//
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-4.osd-profile-replicated-pg-v8.t-osderasureoptimizedk3m1copyfromhistory key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=4 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width,osd-shard-history
//scenario:covers CLIENT to OSD
//fixture:isolated pauses each acting OSD for a store copy; no wait for every PG clean without pg_temp afterwards
func TestCephOSDErasureOptimizedK3M1CopyFromHistoryIntegration(t *testing.T) {
	erasureCopyFromHistoryScenario(t, erasureK3M1)
}

// TestCephOSDErasureOptimizedK4M2CopyFromHistoryIntegration is erasureCopyFromHistoryScenario on optimized isa
// k=4,m=2 (six OSDs; nonprimary shards {1,2,3}).
//
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-6.osd-profile-replicated-pg-v8.t-osderasureoptimizedk4m2copyfromhistory key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=6 osd_profile=replicated-pg-v8 capabilities=osd-erasure-width-six,osd-shard-history
//scenario:covers CLIENT to OSD
//fixture:isolated pauses each acting OSD for a store copy; no wait for every PG clean without pg_temp afterwards
func TestCephOSDErasureOptimizedK4M2CopyFromHistoryIntegration(t *testing.T) {
	erasureCopyFromHistoryScenario(t, erasureK4M2)
}

func TestCopyFromShardObservation(t *testing.T) {
	zero, one, seven := 0, 1, uint64(7)
	want := copyFromHistoryWant{object: "4:53c99ff5:::dst:head", version: "28'3", sourceUserVersion: 7}
	entry := pgHistoryLocation{Tier: "log", Index: 2, Version: "28'3", Op: "modify", Object: want.object, ReturnCode: &zero}
	extra := pgHistoryLocation{Tier: "extra_reqids", Index: 2, ExtraIndex: &zero, Version: "28'3", Op: "modify", Object: want.object, UserVersion: &seven}
	list := func(l ...pgHistoryLocation) []pgHistoryLocation { return l }
	// The three observations a shard may show.
	for name, c := range map[string]struct {
		copyKey, sourceKey []pgHistoryLocation
		want               copyFromShardHistory
		text               string
	}{
		"parent and extra": {list(entry), list(extra), copyFromShardHistory{Parent: true, Extra: true}, "parent entry present, extra request ID present"},
		"parent only":      {list(entry), nil, copyFromShardHistory{Parent: true}, "parent entry present, extra request ID missing"},
		"no parent":        {nil, nil, copyFromShardHistory{}, "parent entry missing"},
	} {
		got, err := copyFromShardObservation(c.copyKey, c.sourceKey, want)
		if err != nil || got != c.want || got.String() != c.text {
			t.Errorf("%s: %+v %q %v", name, got, got, err)
		}
	}
	change := func(l pgHistoryLocation, edit func(*pgHistoryLocation)) []pgHistoryLocation {
		edit(&l)
		return []pgHistoryLocation{l}
	}
	six, failed := uint64(6), -5
	// Everything else contradicts one acknowledged copy and is never
	// reported as a missing parent or a missing extra request ID.
	for name, c := range map[string]struct {
		copyKey, sourceKey []pgHistoryLocation
	}{
		"source without the parent":    {nil, list(extra)},
		"source as a lone duplicate":   {nil, change(extra, func(l *pgHistoryLocation) { l.Tier, l.ExtraIndex, l.UserVersion = "dups", nil, nil })},
		"parent twice":                 {list(entry, entry), list(extra)},
		"parent twice, no source":      {list(entry, entry), nil},
		"parent only a duplicate":      {change(entry, func(l *pgHistoryLocation) { l.Tier, l.Op, l.Object, l.ReturnCode = "dups", "", "", nil }), nil},
		"parent is an extra":           {list(extra), nil},
		"parent in the duplicate tier": {change(entry, func(l *pgHistoryLocation) { l.Tier = "dups" }), nil},
		"parent with an extra index":   {change(entry, func(l *pgHistoryLocation) { l.ExtraIndex = &zero }), nil},
		"parent failed":                {change(entry, func(l *pgHistoryLocation) { l.ReturnCode = &failed }), nil},
		"parent without a return code": {change(entry, func(l *pgHistoryLocation) { l.ReturnCode = nil }), nil},
		"parent is a delete":           {change(entry, func(l *pgHistoryLocation) { l.Op = "delete" }), nil},
		"parent on another object":     {change(entry, func(l *pgHistoryLocation) { l.Object = "4:53c99ff5:::other:head" }), nil},
		"parent at another version":    {change(entry, func(l *pgHistoryLocation) { l.Version = "28'4" }), nil},
		"source twice":                 {list(entry), list(extra, extra)},
		"source as its own entry":      {list(entry), change(entry, func(l *pgHistoryLocation) { l.Index, l.Version = 3, "28'4" })},
		"source only a duplicate":      {list(entry), change(extra, func(l *pgHistoryLocation) { l.Tier, l.ExtraIndex, l.UserVersion = "dups", nil, nil })},
		"source on another entry":      {list(entry), change(extra, func(l *pgHistoryLocation) { l.Index, l.Version = 1, "28'2" })},
		"source not the first extra":   {list(entry), change(extra, func(l *pgHistoryLocation) { l.ExtraIndex = &one })},
		"other source user version":    {list(entry), change(extra, func(l *pgHistoryLocation) { l.UserVersion = &six })},
		"source user version missing":  {list(entry), change(extra, func(l *pgHistoryLocation) { l.UserVersion = nil })},
	} {
		if got, err := copyFromShardObservation(c.copyKey, c.sourceKey, want); err == nil || got != (copyFromShardHistory{}) {
			t.Errorf("contradictory shard history classified as %q: %s", got, name)
		}
	}
}

func TestCheckShardHistory(t *testing.T) {
	route := osdFixtureOracle{Up: []int32{1, 3, 2, 0}, Acting: []int32{1, 3, 2, 0}, ID: 1, PrimaryID: 1, Shard: 0, Epoch: 28, PGID: "4.2", Address: "v2:192.0.2.11:6800/1"}
	targets := []pgHistoryTarget{{Type: "client", Num: 4722, Inc: 9, TID: 2}, {Type: "client", Num: 4722, Inc: 7, TID: 1}, {Type: "client", Num: 4722, Inc: 7, TID: 2}}
	// Synthetic dump text; no daemon produced it. Only the quoted identities
	// matter to the independent count.
	raw := []byte(`{"pg_log_t":{"log":[{"reqid":"client.4722.9:2","extra_reqids":[{"reqid":"client.4722.7:1","user_version":"1"}]}],"dups":[]}}`)
	digest := sha256.Sum256(raw)
	zero := 0
	build := func() shardHistorySnapshot {
		s := shardHistorySnapshot{Complete: true, Before: route, After: route, PGID: route.PGID, Acting: slices.Clone(route.Acting), AllActingShards: true}
		s.Before.Up, s.Before.Acting = slices.Clone(route.Up), slices.Clone(route.Acting)
		s.After.Up, s.After.Acting = slices.Clone(route.Up), slices.Clone(route.Acting)
		for i, osd := range route.Acting {
			shard := shardHistoryShard{Index: i, OSD: osd, SPG: "4.2s" + strconv.Itoa(i), Whoami: strconv.Itoa(int(osd)), Complete: true,
				Bytes: len(raw), LimitBytes: 64 << 10, SHA256: hex.EncodeToString(digest[:]), Raw: base64.StdEncoding.EncodeToString(raw),
				Head: "28'3", Tail: "0'0", LastUpdate: "28'3", LastComplete: "28'3", LastEntry: "28'3", LogEntries: 1, ExtraReqidEntries: 1}
			for j, target := range targets {
				var locations []pgHistoryLocation
				if j == 0 {
					locations = []pgHistoryLocation{{Tier: "log", Version: "28'3", Op: "modify", ReturnCode: &zero}}
				}
				if j == 1 {
					locations = []pgHistoryLocation{{Tier: "extra_reqids", ExtraIndex: &zero, Version: "28'3", Op: "modify"}}
				}
				shard.Targets = append(shard.Targets, struct {
					Reqid     string              `json:"reqid"`
					Locations []pgHistoryLocation `json:"locations"`
				}{target.String(), locations})
			}
			s.Shards = append(s.Shards, shard)
		}
		return s
	}
	if err := checkShardHistory(build(), route, targets, nil); err != nil {
		t.Fatal("complete attributed receipt refused:", err)
	}
	newer := build()
	newer.Before.Epoch, newer.After.Epoch = 29, 29
	if err := checkShardHistory(newer, route, targets, nil); err != nil {
		t.Fatal("identical brackets at a newer epoch refused:", err)
	}
	// A head newer than the last entry is accepted only on a shard the
	// caller lists, and only when the oracle admitted exactly those shards.
	advance := func(s *shardHistorySnapshot, shard int) {
		s.Shards[shard].Head, s.Shards[shard].LastUpdate, s.Shards[shard].LastComplete, s.Shards[shard].HeadPastEntries = "28'4", "28'4", "28'4", true
	}
	for name, c := range map[string]struct {
		nonprimary, past []int
		shard            int
		accepted         bool
	}{
		"the admitted nonprimary shard":       {[]int{1}, []int{1}, 1, true},
		"no shard admitted":                   {[]int{1}, nil, 1, false},
		"an empty admission":                  {[]int{1}, []int{}, 1, false},
		"another shard admitted":              {[]int{2}, []int{2}, 1, false},
		"the primary's shard":                 {[]int{1}, []int{1}, 0, false},
		"a parity shard":                      {[]int{1}, []int{1}, 3, false},
		"the oracle admitted no shard":        {nil, []int{1}, 1, false},
		"the oracle admitted another shard":   {[]int{2}, []int{1}, 1, false},
		"the oracle admitted one shard more":  {[]int{1, 2}, []int{1}, 1, false},
		"the caller admitted one shard more":  {[]int{1}, []int{1, 2}, 1, false},
		"the oracle's set in another order":   {[]int{2, 1}, []int{1, 2}, 1, false},
		"both admit two shards, in one order": {[]int{1, 2}, []int{1, 2}, 2, true},
	} {
		s := build()
		s.NonprimaryShards = c.nonprimary
		advance(&s, c.shard)
		if err := checkShardHistory(s, route, targets, c.past); (err == nil) != c.accepted {
			t.Errorf("a head past the last entry on shard %d, %s: %v", c.shard, name, err)
		}
	}
	// With an admission, an ordinary receipt needs the same nonprimary set.
	ordinary := build()
	ordinary.NonprimaryShards = []int{1}
	if err := checkShardHistory(ordinary, route, targets, []int{1}); err != nil {
		t.Error("ordinary receipt with an admitted shard refused:", err)
	}
	if err := checkShardHistory(build(), route, targets, []int{1}); err == nil {
		t.Error("receipt without the oracle's nonprimary shards accepted for an admission")
	}
	for name, edit := range map[string]func(*shardHistorySnapshot){
		"incomplete receipt":             func(s *shardHistorySnapshot) { s.Complete = false },
		"recorded failure":               func(s *shardHistorySnapshot) { s.Failures = []string{"shard 1 (osd.3): offline log exited 1"} },
		"not every acting shard":         func(s *shardHistorySnapshot) { s.AllActingShards = false },
		"absence claimed":                func(s *shardHistorySnapshot) { s.AbsenceEstablished = true },
		"epoch moved during the capture": func(s *shardHistorySnapshot) { s.After.Epoch++ },
		"acting order moved": func(s *shardHistorySnapshot) {
			s.After.Acting[1], s.After.Acting[2] = s.After.Acting[2], s.After.Acting[1]
		},
		"up set moved":                     func(s *shardHistorySnapshot) { s.After.Up[3] = 4 },
		"address changed":                  func(s *shardHistorySnapshot) { s.After.Address = "v2:192.0.2.11:6801/2" },
		"pg_temp appeared":                 func(s *shardHistorySnapshot) { s.After.PGTemp = true },
		"both brackets on another primary": func(s *shardHistorySnapshot) { s.Before.PrimaryID, s.After.PrimaryID = 3, 3 },
		"both brackets on another target":  func(s *shardHistorySnapshot) { s.Before.ID, s.After.ID = 3, 3 },
		"both brackets with another up set": func(s *shardHistorySnapshot) {
			s.Before.Up, s.After.Up = []int32{1, 3, 2, 4}, []int32{1, 3, 2, 4}
		},
		"both brackets under a pg_temp": func(s *shardHistorySnapshot) { s.Before.PGTemp, s.After.PGTemp = true, true },
		"both brackets in another order": func(s *shardHistorySnapshot) {
			s.Before.Acting, s.After.Acting = []int32{3, 1, 2, 0}, []int32{3, 1, 2, 0}
		},
		"both brackets at another address": func(s *shardHistorySnapshot) {
			s.Before.Address, s.After.Address = "v2:192.0.2.9:6800/1", "v2:192.0.2.9:6800/1"
		},
		"both brackets on another shard":  func(s *shardHistorySnapshot) { s.Before.Shard, s.After.Shard = 2, 2 },
		"both brackets in another PG":     func(s *shardHistorySnapshot) { s.Before.PGID, s.After.PGID = "4.3", "4.3" },
		"both brackets at an older epoch": func(s *shardHistorySnapshot) { s.Before.Epoch, s.After.Epoch = 27, 27 },
		"receipt for another PG":          func(s *shardHistorySnapshot) { s.PGID = "4.3" },
		"receipt acting reordered":        func(s *shardHistorySnapshot) { s.Acting[0], s.Acting[3] = s.Acting[3], s.Acting[0] },
		"a shard is missing":              func(s *shardHistorySnapshot) { s.Shards = s.Shards[:3] },
		"a shard is repeated":             func(s *shardHistorySnapshot) { s.Shards = append(s.Shards, s.Shards[3]) },
		"shard incomplete":                func(s *shardHistorySnapshot) { s.Shards[2].Complete = false },
		"shard failure":                   func(s *shardHistorySnapshot) { s.Shards[2].Failures = []string{"the OSD was not resumed"} },
		"shards swapped":                  func(s *shardHistorySnapshot) { s.Shards[1], s.Shards[2] = s.Shards[2], s.Shards[1] },
		"wrong index":                     func(s *shardHistorySnapshot) { s.Shards[1].Index = 2 },
		"wrong OSD":                       func(s *shardHistorySnapshot) { s.Shards[1].OSD = 2 },
		"wrong shard collection":          func(s *shardHistorySnapshot) { s.Shards[1].SPG = "4.2s0" },
		"collection of another PG":        func(s *shardHistorySnapshot) { s.Shards[1].SPG = "4.3s1" },
		"another store's whoami":          func(s *shardHistorySnapshot) { s.Shards[1].Whoami = "1" },
		"no whoami":                       func(s *shardHistorySnapshot) { s.Shards[1].Whoami = "" },
		"missing set not empty":           func(s *shardHistorySnapshot) { s.Shards[3].MissingEntries = 1 },
		"log behind the info":             func(s *shardHistorySnapshot) { s.Shards[3].LastUpdate = "28'4" },
		"last_complete behind":            func(s *shardHistorySnapshot) { s.Shards[3].LastComplete = "28'2" },
		"no last entry":                   func(s *shardHistorySnapshot) { s.Shards[3].LastEntry = "" },
		"last entry behind the head":      func(s *shardHistorySnapshot) { s.Shards[3].LastEntry = "28'2" },
		"head past entries at the head":   func(s *shardHistorySnapshot) { s.Shards[3].HeadPastEntries = true },
		"head past entries, not admitted": func(s *shardHistorySnapshot) { s.Shards[1].LastEntry, s.Shards[1].HeadPastEntries = "28'2", true },
		"no head": func(s *shardHistorySnapshot) {
			s.Shards[3].Head, s.Shards[3].LastUpdate, s.Shards[3].LastComplete = "", "", ""
		},
		// The decoder still returns every byte before the stray character.
		"raw is not base64": func(s *shardHistorySnapshot) { s.Shards[0].Raw += "%" },
		"raw is empty": func(s *shardHistorySnapshot) {
			empty := sha256.Sum256(nil)
			s.Shards[0].Raw, s.Shards[0].Bytes, s.Shards[0].SHA256 = "", 0, hex.EncodeToString(empty[:])
			for j := range s.Shards[0].Targets {
				s.Shards[0].Targets[j].Locations = nil
			}
		},
		"raw length differs":  func(s *shardHistorySnapshot) { s.Shards[0].Bytes++ },
		"raw digest differs":  func(s *shardHistorySnapshot) { s.Shards[0].SHA256 = strings.Repeat("0", 64) },
		"raw over its bound":  func(s *shardHistorySnapshot) { s.Shards[0].LimitBytes = len(raw) - 1 },
		"a target is missing": func(s *shardHistorySnapshot) { s.Shards[0].Targets = s.Shards[0].Targets[:2] },
		"an unrequested target": func(s *shardHistorySnapshot) {
			s.Shards[0].Targets = append(s.Shards[0].Targets, s.Shards[0].Targets[2])
		},
		"targets reordered": func(s *shardHistorySnapshot) {
			s.Shards[0].Targets[0], s.Shards[0].Targets[1] = s.Shards[0].Targets[1], s.Shards[0].Targets[0]
		},
		"parser missed a position":   func(s *shardHistorySnapshot) { s.Shards[0].Targets[1].Locations = nil },
		"parser invented a position": func(s *shardHistorySnapshot) { s.Shards[0].Targets[2].Locations = s.Shards[0].Targets[0].Locations },
		"parser doubled a position": func(s *shardHistorySnapshot) {
			l := s.Shards[0].Targets[0].Locations
			s.Shards[0].Targets[0].Locations = append(l, l...)
		},
		"no shard at all": func(s *shardHistorySnapshot) { s.Shards = nil },
		"raw replaced after the digest": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString(append(slices.Clone(raw), ' '))
		},
	} {
		s := build()
		edit(&s)
		if err := checkShardHistory(s, route, targets, nil); err == nil {
			t.Error("shard-history receipt accepted:", name)
		}
	}

	// A degraded PG: acting index 2 is empty. Its absent entry is accepted
	// in place, and only there, and the receipt claims no full acting set.
	degraded := route
	degraded.Up, degraded.Acting = []int32{1, 3, crushItemNone, 0}, []int32{1, 3, crushItemNone, 0}
	lost := func() shardHistorySnapshot {
		s := build()
		s.Before.Up, s.Before.Acting = slices.Clone(degraded.Up), slices.Clone(degraded.Acting)
		s.After.Up, s.After.Acting = slices.Clone(degraded.Up), slices.Clone(degraded.Acting)
		s.Acting, s.AllActingShards, s.AbsentShards = slices.Clone(degraded.Acting), false, []int{2}
		s.Shards[2] = shardHistoryShard{Index: 2, OSD: crushItemNone, SPG: "4.2s2", Absent: true, Complete: true, LimitBytes: 64 << 10}
		return s
	}
	if err := checkShardHistory(lost(), degraded, targets, nil); err != nil {
		t.Fatal("degraded receipt refused:", err)
	}
	for name, edit := range map[string]func(*shardHistorySnapshot){
		"claims every acting shard":      func(s *shardHistorySnapshot) { s.AllActingShards = true },
		"no absent shard listed":         func(s *shardHistorySnapshot) { s.AbsentShards = nil },
		"another absent shard listed":    func(s *shardHistorySnapshot) { s.AbsentShards = []int{1} },
		"the empty position not absent":  func(s *shardHistorySnapshot) { s.Shards[2].Absent = false },
		"the empty position incomplete":  func(s *shardHistorySnapshot) { s.Shards[2].Complete = false },
		"the empty position was read":    func(s *shardHistorySnapshot) { s.Shards[2].Raw = s.Shards[1].Raw },
		"the empty position has a store": func(s *shardHistorySnapshot) { s.Shards[2].Whoami = "2" },
		"the empty position has targets": func(s *shardHistorySnapshot) { s.Shards[2].Targets = s.Shards[1].Targets },
		"the empty position elsewhere":   func(s *shardHistorySnapshot) { s.Shards[2].SPG = "4.2s1" },
		"a present shard absent": func(s *shardHistorySnapshot) {
			s.Shards[1].Absent = true
		},
	} {
		s := lost()
		edit(&s)
		if err := checkShardHistory(s, degraded, targets, nil); err == nil {
			t.Error("degraded shard-history receipt accepted:", name)
		}
	}
	if err := checkShardHistory(lost(), route, targets, nil); err == nil {
		t.Error("a degraded receipt accepted for the full placement")
	}

	// The stopped lost osd.2 read at the empty position: checked like a
	// present shard, attributed to osd.2, and only when it was asked for.
	read := func() shardHistorySnapshot {
		s := lost()
		full := build()
		s.Shards[2] = full.Shards[2]
		s.Shards[2].Absent, s.Shards[2].Lost = true, true
		two := int32(2)
		s.LostOSD = &two
		return s
	}
	if err := checkShardHistoryLost(read(), degraded, targets, nil, 2); err != nil {
		t.Fatal("the lost OSD's read refused:", err)
	}
	if err := checkShardHistoryLost(lost(), degraded, targets, nil, 2); err == nil {
		t.Error("a capture without the lost OSD's read accepted when it was asked for")
	}
	if err := checkShardHistory(read(), degraded, targets, nil); err == nil {
		t.Error("a lost OSD's read accepted when none was asked for")
	}
	for name, edit := range map[string]func(*shardHistorySnapshot){
		"another lost OSD":       func(s *shardHistorySnapshot) { three := int32(3); s.LostOSD = &three },
		"no lost OSD":            func(s *shardHistorySnapshot) { s.LostOSD = nil },
		"not recorded lost":      func(s *shardHistorySnapshot) { s.Shards[2].Lost = false },
		"not recorded absent":    func(s *shardHistorySnapshot) { s.Shards[2].Absent = false },
		"another store":          func(s *shardHistorySnapshot) { s.Shards[2].Whoami = "3" },
		"attributed to the slot": func(s *shardHistorySnapshot) { s.Shards[2].OSD = crushItemNone },
		"incomplete":             func(s *shardHistorySnapshot) { s.Shards[2].Complete = false },
		"behind its head":        func(s *shardHistorySnapshot) { s.Shards[2].LastComplete = "28'2" },
		"identity miscounted":    func(s *shardHistorySnapshot) { s.Shards[2].Targets[0].Locations = nil },
		"a present shard lost":   func(s *shardHistorySnapshot) { s.Shards[1].Lost = true },
	} {
		s := read()
		edit(&s)
		if err := checkShardHistoryLost(s, degraded, targets, nil, 2); err == nil {
			t.Error("lost-store receipt accepted:", name)
		}
	}
}

func TestShardHistoryAttributed(t *testing.T) {
	route := osdFixtureOracle{Up: []int32{1, 3, 2, 0}, Acting: []int32{1, 3, 2, 0}, Replicas: 4, Pool: 4, Name: "dst", PoolType: 3, ID: 1, PrimaryID: 1, Shard: 0, Epoch: 28, PGID: "4.2", Address: "v2:192.0.2.11:6800/1"}
	targets := []pgHistoryTarget{{Type: "client", Num: 4722, Inc: 9, TID: 2}}
	raw := []byte(`{"pg_log_t":{"log":[{"reqid":"client.4722.9:2"}],"dups":[]}}`)
	digest := sha256.Sum256(raw)
	zero := 0
	// Identical capture brackets at epoch 30 for requests judged at 28.
	at := func(epoch uint32) osdFixtureOracle {
		r := route
		r.Up, r.Acting, r.Epoch = slices.Clone(route.Up), slices.Clone(route.Acting), epoch
		return r
	}
	s := shardHistorySnapshot{Complete: true, Before: at(30), After: at(30), PGID: route.PGID, Acting: slices.Clone(route.Acting), AllActingShards: true}
	for i, osd := range route.Acting {
		s.Shards = append(s.Shards, shardHistoryShard{Index: i, OSD: osd, SPG: "4.2s" + strconv.Itoa(i), Whoami: strconv.Itoa(int(osd)), Complete: true,
			Bytes: len(raw), LimitBytes: 64 << 10, SHA256: hex.EncodeToString(digest[:]), Raw: base64.StdEncoding.EncodeToString(raw),
			Head: "28'3", Tail: "0'0", LastUpdate: "28'3", LastComplete: "28'3", LastEntry: "28'3", LogEntries: 1,
			Targets: []struct {
				Reqid     string              `json:"reqid"`
				Locations []pgHistoryLocation `json:"locations"`
			}{{targets[0].String(), []pgHistoryLocation{{Tier: "log", Version: "28'3", Op: "modify", ReturnCode: &zero}}}}})
	}
	// The receipt alone accepts the newer brackets: the gap the witness
	// closes.
	if err := checkShardHistory(s, route, targets, nil); err != nil {
		t.Fatal("receipt with identical brackets at a newer epoch refused:", err)
	}
	observe := func(epoch, since uint32) copyIntervalObservation {
		before, after, code := at(epoch), at(epoch), 0
		return copyIntervalObservation{Before: &before, After: &after, Code: &code,
			Query: &copyIntervalQuery{State: "active+clean", Epoch: epoch, Up: route.Up, Acting: route.Acting, PGID: "4.2s0", SameIntervalSince: since}}
	}
	if err := shardHistoryAttributed(s, observe(30, 29), route); !errors.Is(err, errCopyIntervalChanged) {
		t.Error("a capture in an interval that started after the requests' epoch was attributed:", err)
	}
	if err := shardHistoryAttributed(s, observe(30, 28), route); err != nil {
		t.Error("a capture in the requests' interval refused:", err)
	}
	if err := shardHistoryAttributed(s, observe(31, 25), route); err != nil {
		t.Error("an observation at a later map in the requests' interval refused:", err)
	}
	// An observation that predates the second bracket says nothing.
	if err := shardHistoryAttributed(s, observe(29, 28), route); err == nil || errors.Is(err, errCopyIntervalChanged) {
		t.Error("an observation before the capture's second bracket judged:", err)
	}
	// The same PG and interval observed through another of its objects is
	// no observation of the route, and says nothing about the interval.
	other := observe(30, 28)
	b := *other.Before
	b.Name, b.Hash, b.RawPGID = "another-object", 0x30af615c, "4.30af615c"
	other.Before, other.After = &b, &b
	if err := shardHistoryAttributed(s, other, route); err == nil || errors.Is(err, errCopyIntervalChanged) {
		t.Error("an observation of another object of the PG judged:", err)
	}
	for name, edit := range map[string]func(*copyIntervalObservation){
		"another primary": func(o *copyIntervalObservation) {
			b := *o.Before
			b.ID, b.PrimaryID, b.Shard = 3, 3, 1
			o.Before, o.After = &b, &b
		},
		"another acting set": func(o *copyIntervalObservation) { o.Query.Acting = []int32{1, 2, 3, 0} },
		"another spg":        func(o *copyIntervalObservation) { o.Query.PGID = "4.2s1" },
	} {
		o := observe(30, 28)
		edit(&o)
		if err := shardHistoryAttributed(s, o, route); !errors.Is(err, errCopyIntervalChanged) {
			t.Errorf("%s attributed to the requests' interval: %v", name, err)
		}
	}

	// Re-observation: an incomplete observation is taken again, a changed
	// interval ends the observations, and none complete is no verdict.
	seq := func(o ...copyIntervalObservation) (func() copyIntervalObservation, *int) {
		n := 0
		return func() copyIntervalObservation { n++; return o[min(n, len(o))-1] }, &n
	}
	incomplete := observe(30, 28)
	incomplete.Query, incomplete.QueryFailure = nil, "pg query returned -11"
	pause := func() {}
	next, n := seq(incomplete, observe(30, 28))
	if o, k, err := shardHistoryAwaitAttributed(next, s, route, 5, pause); err != nil || k != 2 || *n != 2 || o.Query.SameIntervalSince != 28 {
		t.Error("held interval after one incomplete observation:", k, err)
	}
	next, n = seq(observe(30, 29), observe(30, 28))
	if _, k, err := shardHistoryAwaitAttributed(next, s, route, 5, pause); !errors.Is(err, errCopyIntervalChanged) || k != 1 || *n != 1 {
		t.Error("a changed interval was observed again:", k, err)
	}
	next, n = seq(incomplete)
	if _, k, err := shardHistoryAwaitAttributed(next, s, route, 3, pause); err == nil || errors.Is(err, errCopyIntervalChanged) || k != 3 || *n != 3 {
		t.Error("no complete observation judged:", k, err)
	}

	// Precedence: every kind of observation, alone and combined with a
	// fault that a later check would read as an interval change, has one
	// class. An observation that cannot carry a verdict must not end the
	// observations, so each incomplete kind followed by a current held
	// observation is attributed at the second, and each changed kind ends
	// them at the first.
	type class int
	const (
		held class = iota
		incompleteClass
		changed
	)
	shard := func(o *copyIntervalObservation) {
		b := *o.Before
		b.ID, b.PrimaryID, b.Shard = 3, 3, 1
		o.Before, o.After = &b, &b
		o.Query.PGID = "4.2s1"
	}
	later := func(o *copyIntervalObservation) { o.Query.SameIntervalSince = 29 }
	object := func(o *copyIntervalObservation) {
		b := *o.Before
		b.Name, b.Hash = "dup-history-filler", 0x30af615c
		o.Before, o.After = &b, &b
	}
	kinds := map[string]struct {
		epoch, since uint32
		edits        []func(*copyIntervalObservation)
		want         class
	}{
		"current, held":                         {30, 28, nil, held},
		"current, later map":                    {31, 28, nil, held},
		"current, later interval":               {30, 29, []func(*copyIntervalObservation){later}, changed},
		"current, another primary shard":        {30, 28, []func(*copyIntervalObservation){shard}, changed},
		"current, another spg":                  {30, 28, []func(*copyIntervalObservation){func(o *copyIntervalObservation) { o.Query.PGID = "4.2s1" }}, changed},
		"current, another acting set":           {30, 28, []func(*copyIntervalObservation){func(o *copyIntervalObservation) { o.Query.Acting = []int32{1, 2, 3, 0} }}, changed},
		"stale before the bracket":              {29, 28, nil, incompleteClass},
		"stale, another primary shard":          {29, 28, []func(*copyIntervalObservation){shard}, incompleteClass},
		"stale, later interval":                 {29, 29, []func(*copyIntervalObservation){later}, incompleteClass},
		"older than the route, another shard":   {27, 26, []func(*copyIntervalObservation){shard}, incompleteClass},
		"another object":                        {30, 28, []func(*copyIntervalObservation){object}, incompleteClass},
		"another object, later interval":        {30, 29, []func(*copyIntervalObservation){object, later}, incompleteClass},
		"another object, another primary shard": {30, 28, []func(*copyIntervalObservation){object, shard}, incompleteClass},
		"stale, another object":                 {29, 28, []func(*copyIntervalObservation){object}, incompleteClass},
		"no query, another primary shard":       {30, 28, []func(*copyIntervalObservation){shard, func(o *copyIntervalObservation) { o.Query, o.QueryFailure = nil, "pg query returned -11" }}, incompleteClass},
		"refused query, later interval":         {30, 29, []func(*copyIntervalObservation){later, func(o *copyIntervalObservation) { c := -2; o.Code = &c }}, incompleteClass},
		"primary behind, later interval":        {30, 29, []func(*copyIntervalObservation){later, func(o *copyIntervalObservation) { o.Query.Epoch = 29 }}, incompleteClass},
		"records differ, another primary shard": {30, 28, []func(*copyIntervalObservation){shard, func(o *copyIntervalObservation) { a := *o.After; a.Epoch++; o.After = &a }}, incompleteClass},
		"record missing, later interval":        {30, 29, []func(*copyIntervalObservation){later, func(o *copyIntervalObservation) { o.After = nil }}, incompleteClass},
		"no record at all":                      {30, 28, []func(*copyIntervalObservation){func(o *copyIntervalObservation) { o.Before, o.After, o.PlacementFailure = nil, nil, "no map" }}, incompleteClass},
	}
	build := func(epoch, since uint32, edits []func(*copyIntervalObservation)) copyIntervalObservation {
		o := observe(epoch, since)
		for _, edit := range edits {
			edit(&o)
		}
		return o
	}
	for name, c := range kinds {
		err := shardHistoryAttributed(s, build(c.epoch, c.since, c.edits), route)
		got := held
		switch {
		case errors.Is(err, errCopyIntervalChanged):
			got = changed
		case err != nil:
			got = incompleteClass
		}
		if got != c.want {
			t.Errorf("%s judged as class %d, want %d: %v", name, got, c.want, err)
		}
		next, n := seq(build(c.epoch, c.since, c.edits), observe(30, 28))
		_, k, err := shardHistoryAwaitAttributed(next, s, route, 5, pause)
		switch c.want {
		case held:
			if err != nil || k != 1 || *n != 1 {
				t.Errorf("%s, then current: attributed at observation %d of %d: %v", name, k, *n, err)
			}
		case incompleteClass:
			if err != nil || k != 2 || *n != 2 {
				t.Errorf("%s, then current: %v at observation %d of %d; want attributed at the second", name, err, k, *n)
			}
		case changed:
			if !errors.Is(err, errCopyIntervalChanged) || k != 1 || *n != 1 {
				t.Errorf("%s, then current: %v at observation %d of %d; want a change at the first", name, err, k, *n)
			}
		}
	}
}
