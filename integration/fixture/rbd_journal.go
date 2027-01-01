package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The RBD journaling acceptance reuses the RBD base scope (token, owned pool
// and both identities) and adds one more native librbd image to the owned
// pool, created only on the test's request, with the exclusive-lock and
// journaling features. The Go test reads the image's journal header and
// journal data objects through the explicit OSD API, registers its own
// journal client and commits positions as a mirror-like consumer would,
// watches the journal header while native librbd writes, and appends journal
// entries in librbd's format under the image's exclusive lock. The closed
// control here only lets native librbd create the image (with one native
// journal client registered at an empty commit position, so that `rbd
// journal inspect` replays every entry), write and discard through librbd,
// observe the journal with librados `exec`, librados reads and the `rbd
// journal info`, `status` and `inspect` commands, and finally replay the
// journal by acquiring the exclusive lock, and run one bounded concurrent
// session in which native librbd and the Go test hand the image's exclusive
// lock to each other while both append to the same journal (proceed signals
// rbd-journal-proceed-<n>, published state rbd-journal-state.json). Every
// native action is journaled
// in rbd-base-owned.json before it is issued and is never reissued; the image
// goes with the owned pool at cleanup. The journal encodings, decodings and
// the append protocol stay in the test-only consumer. Native behavior relied upon:
// cls/journal/cls_journal.cc, cls/journal/cls_journal_client.cc,
// cls/journal/cls_journal_types.cc, journal/Entry.cc,
// journal/JournalMetadata.cc, journal/JournalRecorder.cc,
// journal/ObjectRecorder.cc, journal/Journaler.cc, librbd/Journal.cc,
// librbd/journal/CreateRequest.cc, librbd/journal/Types.cc,
// tools/rbd/action/Journal.cc, pybind/rbd/rbd.pyx and pybind/rados/rados.pyx
// at v20.2.4 (LGPL-2.1 references; no code copied).

// rbdJournalActions is the closed, ordered action sequence of the journal
// control. Each action runs at most once and only after its predecessors.
var rbdJournalActions = []string{"setup", "observe-registered", "write", "observe-committed", "inspect", "replay", "concurrent"}

// capRBDJournalLostAppend admits the lost-append-reply acceptance. Its test
// runs alone on a fresh RBD fixture, and the journal control replaces the
// ordinary sequence with rbdJournalLostAppendActions.
var capRBDJournalLostAppend = defineExclusiveCapability(fixtureRBD, "rbd-journal-lost-append",
	"run one test alone on a fresh RBD fixture with the lost-append-reply journal sequence",
	"RBD=1", nil)

// rbdJournalLostAppendActions is the closed, ordered action sequence of the
// lost-append-reply acceptance: the setup, an observation once the Go test
// holds the image's exclusive lock and its journal tag, a checkpoint (with
// `rbd journal inspect`) while the reply to the Go append is withheld, an
// observation after the Go test recorded its unknown outcome and before it
// releases the lock, and the native replay. The driver does the same work as
// in the ordinary sequence; only the order and the receipt names differ.
var rbdJournalLostAppendActions = []string{"setup", "observe-locked", "checkpoint", "observe-recorded", "replay"}

// capRBDJournalPrimaryChange admits the lost-append-reply sequence on three
// replicated BlueStore OSDs, with a change of the acting primary before the
// Go test resolves its unknown outcome. Its test runs alone on a fresh RBD
// fixture of that topology (rbdReplicas), whose owned pool has a
// single PG, so that the image header, the journal header and every journal
// object share one acting set and one primary.
var capRBDJournalPrimaryChange = defineExclusiveCapability(fixtureRBD, "rbd-journal-primary-change",
	"run one test alone on a fresh three-OSD RBD fixture with the primary-change journal sequence",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

// rbdJournalPrimaryChangeActions is the lost-append-reply sequence with two
// more actions before the replay. `change-primary` first lets the fixture
// mark the OSD that leads the owned pool's PG out, which removes it from the
// PG's up set and makes one of the two other members the acting primary
// (osd/OSDMap.cc _pg_to_raw_osds and _raw_to_up_osds at v20.2.4), and
// then runs the ordinary observation. The OSD keeps running and stays in the
// acting set as its last member. `observe-resubmitted` is the observation after the Go test
// resubmitted its append to the new primary.
//
// The primary is not moved with `osd primary-affinity`: an OSDMap with a
// non-default primary affinity requires CEPH_FEATURE_OSD_PRIMARY_AFFINITY of
// every client (osd/OSDMap.cc get_features), which the legacy-v6 Go client
// does not advertise, so every OSD would refuse its next connection.
var rbdJournalPrimaryChangeActions = []string{"setup", "observe-locked", "checkpoint", "observe-recorded", "change-primary", "observe-resubmitted", "replay"}

// capRBDJournalOwnerLoss admits the lost-append-reply sequence ending in
// the death of the lock owner whose append is uncertain: its test runs alone
// on a fresh RBD fixture, and the journal control replaces the ordinary
// sequence with rbdJournalOwnerLossActions.
var capRBDJournalOwnerLoss = defineExclusiveCapability(fixtureRBD, "rbd-journal-owner-loss",
	"run one test alone on a fresh RBD fixture with the journal owner-loss sequence (native lock break and blocklist)",
	"RBD=1", nil)

// rbdJournalOwnerLossActions is the lost-append-reply sequence up to the
// observation after the recorded unknown outcome, followed by `takeover`
// instead of the replay. The Go owner never releases the lock and its watch
// is no longer renewed. The takeover lists the lock record and the header
// watchers right before its first write (its boundary). Its librbd writes
// then take the lock as the automatic policy does: the run is set up for
// the path where librbd finds the owner's watch listed and requests the
// lock (RequestLock, which the Go test's observer watch receives), then
// blocklists the owner's address and breaks the lock once no watcher
// matches the record (managed_lock/AcquireRequest.cc send_break_lock,
// managed_lock/BreakRequest.cc), acquires it, replays the journal and
// journals and applies its own writes. This driver reports the boundary,
// what is listed after the takeover and the lock state machines' lines of
// librbd's debug log (lock_log); which branch librbd took is the test's to
// judge from them.
// Native behavior relied
// upon in addition to the list above: osd/Watch.cc (a watch is kept for its
// timeout after the last ping) at v20.2.4.
var rbdJournalOwnerLossActions = []string{"setup", "observe-locked", "checkpoint", "observe-recorded", "takeover"}

// capRBDJournalForcedBreak admits the forced-break sequence: its test runs
// alone on a fresh RBD fixture, and the journal control replaces the
// ordinary sequence with rbdJournalForcedBreakActions.
var capRBDJournalForcedBreak = defineExclusiveCapability(fixtureRBD, "rbd-journal-forced-break",
	"run one test alone on a fresh RBD fixture with the journal forced-break sequence (native lock break and blocklist)",
	"RBD=1", nil)

// rbdJournalForcedBreakActions is the forced-break sequence. After the setup
// the Go test takes the image's exclusive lock and appends one journal entry
// with a known answer, which it neither applies nor commits.
// `observe-appended` is the read-only observation of that entry while the
// Go owner's watch is live. `force-break` lets a native librbd instance that
// does not own the lock break it with librbd's lock_break, which blocklists
// the owner's address and removes the lock without asking whether the
// owner is alive (internal.cc lock_break, ManagedLock.cc break_lock,
// managed_lock/BreakRequest.cc with force_break_lock). `observe-fenced` is
// the read-only observation after the Go owner's fenced requests, and
// `takeover` the native writes that acquire the free lock, replay the
// journal and journal their own writes.
var rbdJournalForcedBreakActions = []string{"setup", "observe-locked", "observe-appended", "force-break", "observe-fenced", "takeover"}

// capRBDJournalForcedBreakPending admits the forced-break sequence in which
// the Go owner has two journal appends held at the OSD through the break:
// its test runs alone on a fresh RBD fixture, and the journal control
// replaces the ordinary sequence with rbdJournalForcedBreakPendingActions.
var capRBDJournalForcedBreakPending = defineExclusiveCapability(fixtureRBD, "rbd-journal-forced-break-pending",
	"run one test alone on a fresh RBD fixture with the journal forced-break sequence with pending appends (native lock break, blocklist and OSDMap epoch advance)",
	"RBD=1", nil)

// rbdJournalForcedBreakPendingActions is the forced-break sequence with
// appends pending at the OSD. After the Go owner's answered append
// (`observe-appended`) it sends two more appends that name an OSDMap epoch
// the cluster has not reached, so the OSD holds them (osd/OSD.cc
// dispatch_session_waiting at v20.2.4); `observe-pending` is the
// read-only observation while both are held. `force-break` breaks the lock
// as in the forced-break sequence. `advance-map` runs no native driver: the
// fixture raises the OSDMap epoch as the lock control's pending sequence
// does (rbdLockAdvanceMap), reading the OSD's operations in
// flight before and after, which lets the OSD answer what it held.
// `observe-fenced` follows the answer, `observe-new-connection` the Go
// owner's requests on a new OSD connection, and `takeover` is the native
// takeover of the forced-break sequence.
var rbdJournalForcedBreakPendingActions = []string{"setup", "observe-locked", "observe-appended", "observe-pending", "force-break", "advance-map", "observe-fenced",
	"observe-new-connection", "takeover"}

// capRBDJournalForcedBreakInflight admits the forced-break sequence in which
// the Go owner's journal append has been applied by the OSD and nothing of
// its outcome has reached the Go caller when the lock is broken (the test's
// reply gate holds the reply frame on CRC connections and intercepts the
// received bytes on secure ones): its test runs alone
// on a fresh RBD fixture, and the journal control replaces the ordinary
// sequence with rbdJournalForcedBreakInflightActions.
var capRBDJournalForcedBreakInflight = defineExclusiveCapability(fixtureRBD, "rbd-journal-forced-break-inflight",
	"run one test alone on a fresh RBD fixture with the journal forced-break sequence with an append whose outcome is in flight (native lock break and blocklist)",
	"RBD=1", nil)

// rbdJournalForcedBreakInflightActions is the lost-append-reply sequence up
// to its checkpoint (taken while the Go owner still holds the lock and the
// outcome of its applied append has not reached it), then `force-break`
// while that is still so, `observe-fenced` after the Go caller recorded its
// unknown outcome, and the `takeover` of the forced-break sequence.
var rbdJournalForcedBreakInflightActions = []string{"setup", "observe-locked", "checkpoint", "force-break", "observe-fenced", "takeover"}

// capRBDJournalTrim admits the journal trimming sequence: its test runs alone
// on a fresh RBD fixture whose journaling image is created with the trim
// plan (rbdJournalTrimOrder, rbdJournalPlanFor), and the journal control
// replaces the ordinary sequence with rbdJournalTrimActions.
var capRBDJournalTrim = defineExclusiveCapability(fixtureRBD, "rbd-journal-trim",
	"run one test alone on a fresh RBD fixture with the journal trimming sequence (small journal objects, native oracle client disconnect, lock break and blocklist, native trim)",
	"RBD=1", nil)

// rbdJournalTrimActions is the trimming sequence. After the setup the Go
// test takes the image's exclusive lock and appends until the first object
// set is full, advances the active set and appends to the next one, applies
// and commits all but its last entry. `observe-committed` is the read-only
// observation of that journal. `disconnect-oracle` flags the native oracle
// client disconnected with `rbd journal client disconnect`, so that only the
// image client's commit position can keep an object set
// (journal/JournalTrimmer.cc handle_metadata_updated skips disconnected
// clients). `force-break` breaks the live Go owner's lock as in the
// forced-break sequence. `takeover` takes the free lock, replays the entry
// Go did not commit, journals its own write and, with the trim plan, keeps
// the image open until its own journal trimmer has raised the journal's
// minimum set or a bound passes (trim_wait).
var rbdJournalTrimActions = []string{"setup", "observe-locked", "observe-committed", "disconnect-oracle", "force-break", "takeover"}

// A journal capability selects exactly one ordered sequence. Admission
// checks requirements here. Topology selection uses declares because it
// supplies the very requirements that admission will check.
var journalSequences = []struct {
	capability *fixtureCapability
	actions    []string
}{
	{capRBDJournalMultiPGHold, rbdJournalMultiPGHoldActions},
	{capRBDJournalErasureMultiPGHold, rbdJournalMultiPGHoldActions},
	{capRBDJournalMultiPGLockPaused, rbdJournalMultiPGHoldActions},
	{capRBDJournalMultiPGFenced, rbdJournalMultiPGFencedActions},
	{capRBDJournalErasureMultiPGFenced, rbdJournalMultiPGFencedActions},
	{capRBDJournalMultiPGThree, rbdJournalMultiPGThreeActions},
	{capRBDJournalErasureMultiPGThree, rbdJournalMultiPGThreeActions},
	{capRBDJournalMultiPGThreeFenced, rbdJournalMultiPGThreeFencedActions},
	{capRBDJournalFencedHold, rbdJournalFencedHoldActions},
	{capRBDJournalErasureFencedHold, rbdJournalErasureFencedHoldActions},
	{capRBDJournalFencedPendingHold, rbdJournalFencedHoldActions},
	{capRBDJournalErasureFencedPendingHold, rbdJournalErasureFencedHoldActions},
	{capRBDJournalFencedBetween, rbdJournalFencedHoldActions},
	{capRBDJournalErasureFencedBetween, rbdJournalErasureFencedHoldActions},
	{capRBDJournalErasureFencedSpread, rbdJournalErasureFencedHoldActions},
	{capRBDJournalPrimaryRestartBeforeDown, rbdJournalPrimaryRestartBeforeDownActions},
	{capRBDJournalErasurePrimaryRestartBeforeDown, rbdJournalPrimaryRestartBeforeDownActions},
	{capRBDJournalErasureRollback, rbdJournalPrimaryRestartBeforeDownActions},
	{capRBDJournalForcedBreakInflight, rbdJournalForcedBreakInflightActions},
	{capRBDJournalTrim, rbdJournalTrimActions},
	{capRBDJournalLostAppend, rbdJournalLostAppendActions},
	{capRBDJournalPrimaryChange, rbdJournalPrimaryChangeActions},
	{capRBDJournalOwnerLoss, rbdJournalOwnerLossActions},
	{capRBDJournalForcedBreak, rbdJournalForcedBreakActions},
	{capRBDJournalForcedBreakPending, rbdJournalForcedBreakPendingActions},
	{capRBDJournalReplicaHold, rbdJournalReplicaHoldActions},
	{capRBDJournalHeldPrimaryChange, rbdJournalHeldPrimaryChangeActions},
	{capRBDJournalErasureHeldPrimaryChange, rbdJournalHeldPrimaryChangeActions},
	{capRBDJournalDeadPrimary, rbdJournalDeadPrimaryActions},
	{capRBDJournalErasureDeadPrimary, rbdJournalDeadPrimaryActions},
	{capRBDJournalPendingHold, rbdJournalPendingHoldActions},
	{capRBDJournalErasurePendingHold, rbdJournalPendingHoldActions},
	{capRBDJournalErasureHold, rbdJournalErasureHoldActions},
	{capRBDJournalPrimaryRestart, rbdJournalPrimaryRestartActions},
	{capRBDJournalConsumer, rbdJournalConsumerActions},
}

func rbdJournalActionsFor(p profile) []string {
	for _, seq := range journalSequences {
		if p.admits(seq.capability) {
			return seq.actions
		}
	}
	return rbdJournalActions
}

// rbdJournalBlocklisted names the actions that read the OSDMap blocklist:
// the observations and actions of the owner-loss and forced-break sequences
// from the moment a lock break can have happened.
func rbdJournalBlocklisted(action string) bool {
	return action == "observe-appended" || action == "observe-pending" || action == "force-break" || action == "observe-fenced" || action == "observe-new-connection" ||
		action == "takeover"
}

// rbdJournalLockLogged names the actions whose librbd debug log the driver
// filters into its lock_log output: the lock break and the takeover.
func rbdJournalLockLogged(action string) bool { return action == "force-break" || action == "takeover" }

// rbdJournalPlacement is the MON's placement of one object as `ceph osd map`
// prints it.
type rbdJournalPlacement struct {
	Epoch         uint32 `json:"epoch"`
	Pool          string `json:"pool"`
	PoolID        int64  `json:"pool_id"`
	Object        string `json:"objname"`
	RawPGID       string `json:"raw_pgid"`
	PGID          string `json:"pgid"`
	Up            []int  `json:"up"`
	UpPrimary     int    `json:"up_primary"`
	Acting        []int  `json:"acting"`
	ActingPrimary int    `json:"acting_primary"`
}

// settled says that p names one object of the pool on three distinct OSDs,
// with equal up and acting sets led by their first member.
func (p rbdJournalPlacement) settled(pool, object string) bool {
	members := slices.Clone(p.Acting)
	slices.Sort(members)
	return p.Epoch != 0 && p.Pool == pool && p.Object == object && p.PGID != "" && len(p.Acting) == 3 && len(slices.Compact(members)) == 3 &&
		slices.Equal(p.Up, p.Acting) && p.ActingPrimary == p.Acting[0] && p.UpPrimary == p.ActingPrimary
}

// movedFrom says that p is the placement the PG of before settles on once
// the OSD out was marked out: a newer epoch, the same PG, the two other
// members as the up set, and an acting set that is the up set followed by
// the OSD that was marked out. That OSD is still running and holds the
// data, so the new primary keeps it in the acting set with a pg_temp
// mapping (osd/PeeringState.cc choose_acting at v20.2.4) instead of
// leaving the PG with two copies.
func (p rbdJournalPlacement) movedFrom(before rbdJournalPlacement, out int) bool {
	rest := slices.DeleteFunc(slices.Clone(before.Acting), func(member int) bool { return member == out })
	up := slices.Clone(p.Up)
	slices.Sort(rest)
	slices.Sort(up)
	return p.Epoch > before.Epoch && p.Pool == before.Pool && p.Object == before.Object && p.PGID == before.PGID && len(rest) == 2 && slices.Equal(up, rest) &&
		slices.Equal(p.Acting, append(slices.Clone(p.Up), out)) && p.UpPrimary == p.Up[0] && p.ActingPrimary == p.Up[0]
}

// erasureMovedFrom checks that a primary override leaves every shard in
// its original slot and changes only the acting primary of this PG.
func (p rbdJournalPlacement) erasureMovedFrom(before rbdJournalPlacement, replacement int) bool {
	return p.Epoch > before.Epoch && p.Pool == before.Pool && p.PoolID == before.PoolID &&
		p.Object == before.Object && p.PGID == before.PGID &&
		replacement != before.ActingPrimary && slices.Contains(before.Acting, replacement) &&
		p.UpPrimary == before.UpPrimary && p.ActingPrimary == replacement &&
		slices.Equal(p.Up, before.Up) && slices.Equal(p.Acting, before.Acting)
}

// rbdJournalPrimaryMove is one object's placement before and after the
// primary changed.
type rbdJournalPrimaryMove struct {
	Object string              `json:"object"`
	Moved  bool                `json:"moved"`
	Before rbdJournalPlacement `json:"before"`
	After  rbdJournalPlacement `json:"after"`
}

// rbdJournalPrimaryChange is the administrative part of the `change-primary`
// receipt. Out is -1 if the action did not mark an OSD out.
type rbdJournalPrimaryChange struct {
	Objects   []rbdJournalPrimaryMove `json:"objects"`
	Out       int                     `json:"osd_out"`
	Commands  []string                `json:"commands"`
	Polls     int                     `json:"polls"`
	ElapsedMS int64                   `json:"elapsed_ms"`
}

// rbdJournalPrimaryOps reads one object's placement and marks one OSD out.
// marking is called before that command with the OSD it is about to change,
// so that the cleanup marks it in again whatever the command's outcome.
type rbdJournalPrimaryOps struct {
	place       func(ctx context.Context, object string) (rbdJournalPlacement, error)
	out         func(ctx context.Context, osd int) error
	marking     func(osd int) error
	bound       time.Duration
	pause       time.Duration
	primaryTemp func(context.Context, string, int) error
}

// rbdJournalChangePrimary moves the acting primary from a settled
// three-member placement. Replicated objects share a primary that the
// fixture marks out. The EC journal object has one owned PG, whose
// temporary primary changes while all three shard slots stay in place.
func rbdJournalChangePrimary(ctx context.Context, pool string, objects []string, ops rbdJournalPrimaryOps) (r rbdJournalPrimaryChange, err error) {
	started := time.Now()
	r = rbdJournalPrimaryChange{Objects: []rbdJournalPrimaryMove{}, Out: -1, Commands: []string{}}
	defer func() { r.ElapsedMS = time.Since(started).Milliseconds() }()
	if len(objects) == 0 {
		return r, errors.New("invalid primary-change scope")
	}
	for _, object := range objects {
		before, err := ops.place(ctx, object)
		if err != nil {
			return r, err
		}
		if !before.settled(pool, object) {
			return r, fmt.Errorf("object %s is not on a settled three-member placement", object)
		}
		if len(r.Objects) != 0 && before.ActingPrimary != r.Objects[0].Before.ActingPrimary {
			return r, errors.New("the objects are led by different OSDs")
		}
		r.Objects = append(r.Objects, rbdJournalPrimaryMove{Object: object, Before: before, After: before})
	}
	osd := r.Objects[0].Before.ActingPrimary
	replacement := -1
	if ops.primaryTemp != nil {
		if len(r.Objects) != 1 {
			return r, errors.New("an erasure-coded primary override requires one owned PG")
		}
		before := r.Objects[0].Before
		replacement = before.Acting[1]
		r.Commands = append(r.Commands, fmt.Sprintf("osd primary-temp %s %d", before.PGID, replacement))
		if err := ops.primaryTemp(ctx, before.PGID, replacement); err != nil {
			return r, err
		}
	} else {
		if err := ops.marking(osd); err != nil {
			return r, err
		}
		r.Out = osd
		r.Commands = append(r.Commands, fmt.Sprintf("osd out %d", osd))
		if err := ops.out(ctx, osd); err != nil {
			return r, err
		}
	}
	for deadline := time.Now().Add(ops.bound); ; {
		r.Polls++
		moved := true
		for i := range r.Objects {
			m := &r.Objects[i]
			after, err := ops.place(ctx, m.Object)
			if err != nil {
				return r, fmt.Errorf("read placement of PG %s (last %+v): %w", m.Before.PGID, m.After, err)
			}
			m.After = after
			if ops.primaryTemp != nil {
				m.Moved = after.erasureMovedFrom(m.Before, replacement)
			} else {
				m.Moved = after.movedFrom(m.Before, osd)
			}
			moved = moved && m.Moved
		}
		if moved {
			return r, nil
		}
		if !time.Now().Before(deadline) {
			return r, fmt.Errorf("the acting primary did not move (last placements %.1024s): %w", fmt.Sprintf("%+v", r.Objects), context.DeadlineExceeded)
		}
		select {
		case <-ctx.Done():
			return r, fmt.Errorf("waiting for primary movement (last placements %.1024s): %w", fmt.Sprintf("%+v", r.Objects), ctx.Err())
		case <-time.After(ops.pause):
		}
	}
}

// rbdJournalPrimaryObjects names the objects whose placement the
// `change-primary` action follows: the image header, journal object 0 and
// the journal header.
func rbdJournalPrimaryObjects(poolID int64, imageID string) []string {
	return []string{"rbd_header." + imageID, fmt.Sprintf("journal_data.%d.%s.0", poolID, imageID), "journal." + imageID}
}

func (c *fixtureCluster) rbdJournalPrimaryOps() rbdJournalPrimaryOps {
	x := c.rbdBase
	return rbdJournalPrimaryOps{
		place: func(ctx context.Context, object string) (rbdJournalPlacement, error) {
			var p rbdJournalPlacement
			// A journal data object is in the journal pool, which names
			// it after the header's pool (journal/Journaler.cc).
			pool := x.plan.Pool
			if strings.HasPrefix(object, "journal_data.") && x.journalPlan.JournalPool != "" {
				pool = x.journalPlan.JournalPool
			}
			data, err := c.cephCommand(ctx, "osd", "map", pool, object, "--format", "json")
			if err == nil && (len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &p) != nil) {
				err = errors.New("native object placement unavailable")
			}
			return p, err
		},
		out: func(ctx context.Context, osd int) error {
			_, err := c.cephCommand(ctx, "osd", "out", strconv.Itoa(osd))
			return err
		},
		marking: func(osd int) error {
			if !slices.Contains(x.osdsMarkedOut, osd) {
				x.osdsMarkedOut = append(x.osdsMarkedOut, osd)
			}
			return c.rbdBaseJournal()
		},
		bound: 30 * time.Second, pause: 200 * time.Millisecond,
	}
}

// rbdJournalReadPrimaryTemp checks the stock OSDMap for this owned PG.
func (c *fixtureCluster) rbdJournalReadPrimaryTemp(ctx context.Context, pgid string) (bool, error) {
	data, err := c.cephCommand(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		return false, err
	}
	var dump struct {
		FSID        string            `json:"fsid"`
		PrimaryTemp []json.RawMessage `json:"primary_temp"`
	}
	if len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &dump) != nil || dump.FSID != c.profile.fsid || dump.PrimaryTemp == nil {
		return false, errors.New("native OSDMap primary_temp unavailable")
	}
	return rbdJournalPrimaryTempNames(dump.PrimaryTemp, pgid)
}

// rbdJournalClearPrimaryTemp asks the MON to drop the primary override of pgid.
// Quincy has no `osd rm-primary-temp`, and its CLI refuses the -1 that its MON
// takes instead (mon/MonCommands.h and pybind/ceph_argparse.py at v17.2.8). Its MON
// also drops an override that names the primary the PG has without one
// (OSDMap::clean_temps in osd/OSDMap.cc). With the default primary affinity, which
// the fixture keeps, that is the first member of the up set. The caller verifies the
// OSDMap afterwards.
func rbdJournalClearPrimaryTemp(ctx context.Context, release uint8, pgid string, command func(context.Context, ...string) ([]byte, error)) error {
	if release >= 18 {
		_, err := command(ctx, "osd", "rm-primary-temp", pgid)
		return err
	}
	data, err := command(ctx, "pg", "map", pgid, "--format", "json")
	if err != nil {
		return err
	}
	var placed struct {
		PGID string `json:"pgid"`
		Up   []int  `json:"up"`
	}
	if len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &placed) != nil || placed.PGID != pgid {
		return fmt.Errorf("native placement of PG %s unavailable", pgid)
	}
	// An erasure-coded PG keeps the slot of a missing shard.
	const none = math.MaxInt32
	primary := slices.IndexFunc(placed.Up, func(osd int) bool { return osd >= 0 && osd != none })
	if primary < 0 {
		return fmt.Errorf("PG %s has no OSD up to take its primary override back", pgid)
	}
	_, err = command(ctx, "osd", "primary-temp", pgid, strconv.Itoa(placed.Up[primary]))
	return err
}

// rbdJournalPrimaryTempNames says whether the primary_temp array of `osd
// dump` names pgid. OSDMap::dump writes each override into the array as
// its bare pgid string followed by its bare osd number, not as an object
// (osd/OSDMap.cc at v20.2.4), so the array alternates the two.
func rbdJournalPrimaryTempNames(values []json.RawMessage, pgid string) (bool, error) {
	if len(values)%2 != 0 {
		return false, errors.New("native OSDMap primary_temp is not pgid and osd pairs")
	}
	for i := 0; i < len(values); i += 2 {
		var name string
		var osd int
		if json.Unmarshal(values[i], &name) != nil || json.Unmarshal(values[i+1], &osd) != nil {
			return false, errors.New("native OSDMap primary_temp is not pgid and osd pairs")
		}
		if name == pgid {
			return true, nil
		}
	}
	return false, nil
}

// rbdJournalMarkIn marks every OSD the `change-primary` action marked out in
// again and returns the OSDs the following OSDMap read shows in.
func rbdJournalMarkIn(ctx context.Context, out []int, in func(context.Context, int) error, read func(context.Context) (map[int]bool, error)) ([]int, error) {
	if len(out) == 0 {
		return nil, nil
	}
	var errs []error
	for _, osd := range out {
		errs = append(errs, in(ctx, osd))
	}
	state, err := read(ctx)
	if err != nil {
		return nil, errors.Join(append(errs, err)...)
	}
	var restored []int
	for _, osd := range out {
		if state[osd] {
			restored = append(restored, osd)
		} else {
			errs = append(errs, fmt.Errorf("osd.%d was not marked in again", osd))
		}
	}
	return restored, errors.Join(errs...)
}

func (c *fixtureCluster) rbdJournalMarkInOps() (in func(context.Context, int) error, read func(context.Context) (map[int]bool, error)) {
	in = func(ctx context.Context, osd int) error {
		_, err := c.cephCommand(ctx, "osd", "in", strconv.Itoa(osd))
		return err
	}
	read = func(ctx context.Context) (map[int]bool, error) {
		data, err := c.cephCommand(ctx, "osd", "dump", "--format", "json")
		var dump struct {
			FSID string `json:"fsid"`
			OSDs []struct {
				ID int `json:"osd"`
				In int `json:"in"`
			} `json:"osds"`
		}
		if err == nil && (len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &dump) != nil || dump.FSID != c.profile.fsid) {
			err = errors.New("native OSDMap unavailable")
		}
		if err != nil {
			return nil, err
		}
		state := map[int]bool{}
		for _, o := range dump.OSDs {
			state[o.ID] = o.In == 1
		}
		return state, nil
	}
	return in, read
}

// rbdJournalInspected names the actions that run `rbd journal inspect`.
func rbdJournalInspected(action string) bool {
	return action == "setup" || action == "inspect" || action == "replay" || action == "concurrent" || action == "checkpoint" || action == "takeover" ||
		action == "disconnect-oracle"
}

// rbdJournalPhases is the ordered phase list the concurrent action publishes
// in rbd-journal-state.json and returns in its output.
var rbdJournalPhases = []string{"owner", "issued", "completed", "closed"}

// rbdJournalReadOnly names the observations that change no owned state.
// `rbd journal inspect` registers and unregisters its own journal client, so
// the inspect and checkpoint actions are journaled as mutations.
func rbdJournalReadOnly(action string) bool { return strings.HasPrefix(action, "observe-") }

// rbdJournalBlobViews names the binary views every native journal action
// publishes; the file of view v for action a is rbd-journal-<a>-<v>.bin.
var rbdJournalBlobViews = map[string]string{
	"image_head":      "image-head",
	"journal_objects": "journal-objects",
}

func rbdJournalBlobName(action, key string) string {
	return "rbd-journal-" + action + "-" + rbdJournalBlobViews[key] + ".bin"
}

// rbdJournalObjectCount is the number of journal data objects a non-consumer
// observation reads: the first two object sets of the default splay width
// (four). The trim plan fills set 0. The consumer reads four sets.
const rbdJournalObjectCount = 8

// rbdJournalObjectLimit bounds one journal data object read.
const rbdJournalObjectLimit = 256 << 10

// rbdJournalCalls is the fixed native exec list of every observation on
// `journal.<image id>`: the immutable and mutable metadata, the client list,
// the three clients by id, the next tag tid and the image client's tag list.
var rbdJournalCalls = []string{
	"get_order", "get_splay_width", "get_pool_id", "get_minimum_set", "get_active_set", "client_list",
	"get_client", "get_client", "get_client", "get_next_tag_tid", "tag_list",
}

// RBD_FEATURE_LAYERING | EXCLUSIVE_LOCK | JOURNALING.
const rbdJournalFeatures = 1 | 4 | 64

type rbdJournalEvent struct {
	Kind   string `json:"kind"`
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
}

// rbdJournalPlan is the fixed recipe of the journaling image. SetupEvents
// are librbd writes and discards of the setup action, WriteEvents those of
// the write action, GoWrites the AioWrite events the Go test appends.
// ConcurrentOwnerEvents are the synchronous librbd writes that open the
// concurrent session (native owner), GoConcurrentWrites the AioWrite events
// the Go test appends and applies while it owns the lock, and
// ConcurrentEvents the librbd aio writes issued while Go owns the lock.
// TakeoverEvents are the librbd writes of the takeover action of the
// owner-loss and forced-break sequences.
type rbdJournalPlan struct {
	// JournalOrder is the journal data object order the setup creates the
	// image's journal with; 0 leaves librbd's rbd_journal_order default.
	JournalOrder int `json:"journal_order"`
	// JournalPool is the pool of the journal's data objects, the
	// erasure-coded second owned pool of the erasure-hold sequence; empty
	// keeps them in Pool.
	JournalPool string `json:"journal_pool,omitempty"`
	// JournalSplitPGs is the multi-PG journal pool's PG count: the setup
	// creates the image until its first rbdJournalSplitObjects journal
	// objects hash to different PGs of it; 0 for
	// every other plan.
	JournalSplitPGs int               `json:"journal_split_pgs,omitempty"`
	Pool            string            `json:"pool"`
	BaseImage       string            `json:"base_image"`
	Image           string            `json:"image"`
	Order           int               `json:"order"`
	Size            uint64            `json:"size"`
	Features        uint64            `json:"features"`
	OracleClient    string            `json:"oracle_client"`
	GoClient        string            `json:"go_client"`
	SetupEvents     []rbdJournalEvent `json:"setup_events"`
	WriteEvents     []rbdJournalEvent `json:"write_events"`
	GoWrites        []rbdBaseExtent   `json:"go_writes"`

	ConcurrentOwnerEvents []rbdJournalEvent `json:"concurrent_owner_events"`
	GoConcurrentWrites    []rbdBaseExtent   `json:"go_concurrent_writes"`
	ConcurrentEvents      []rbdJournalEvent `json:"concurrent_events"`
	TakeoverEvents        []rbdJournalEvent `json:"takeover_events"`

	// The consumer plan's producer batches and laggy-client bound; empty and zero in every other plan.
	ProduceEvents           []rbdJournalEvent `json:"produce_events,omitempty"`
	LaggyEvents             []rbdJournalEvent `json:"laggy_events,omitempty"`
	MaxConcurrentObjectSets int               `json:"max_concurrent_object_sets,omitempty"`
}

// rbdJournalPlanFor places a 256 KiB, four-object image: setup writes
// objects 0 to 3 and discards object 3 whole, the write action writes
// objects 0 and 1 and discards object 2 whole, and Go appends writes to
// objects 0 and 1 that only a journal replay applies. Every write is at most
// 8 KiB, below librbd's 16 KiB journal payload limit, so each is one
// AioWrite event; every discard covers a whole 64 KiB object, so librbd's
// 64 KiB discard granularity keeps it. The concurrent session writes objects
// 0 and 2 as the native owner, then Go writes objects 0 to 2 (three entries,
// one per splay offset 0 to 2), and the native aio writes issued while Go
// owns the lock cover objects 0 and 3; the first overlaps the second half of
// Go's first extent, so the image shows which owner wrote last. The
// takeover write covers the first half of Go's first appended extent, so
// the image shows that the replay of that entry came before it.
func rbdJournalPlanFor(token string, trim bool) rbdJournalPlan {
	const k = 1 << 10
	if trim {
		return rbdJournalTrimPlanFor(token)
	}
	return rbdJournalPlan{Pool: "ceph-msgr-rbd-" + token, BaseImage: "ceph-msgr-image-" + token, Image: "ceph-msgr-journal-" + token,
		Order: 16, Size: 256 * k, Features: rbdJournalFeatures,
		OracleClient: "ceph-msgr-oracle-" + token[:8], GoClient: "ceph-msgr-mirror-" + token[:8],
		SetupEvents:           []rbdJournalEvent{{"write", 0, 8 * k}, {"write", 72 * k, 8 * k}, {"write", 136 * k, 4 * k}, {"write", 196 * k, 8 * k}, {"discard", 192 * k, 64 * k}},
		WriteEvents:           []rbdJournalEvent{{"write", 16 * k, 8 * k}, {"write", 80 * k, 4 * k}, {"discard", 128 * k, 64 * k}},
		GoWrites:              []rbdBaseExtent{{40 * k, 4 * k}, {100 * k, 4 * k}},
		ConcurrentOwnerEvents: []rbdJournalEvent{{"write", 24 * k, 4 * k}, {"write", 152 * k, 4 * k}},
		GoConcurrentWrites:    []rbdBaseExtent{{48 * k, 8 * k}, {112 * k, 4 * k}, {176 * k, 4 * k}},
		ConcurrentEvents:      []rbdJournalEvent{{"write", 52 * k, 4 * k}, {"write", 200 * k, 4 * k}, {"write", 232 * k, 4 * k}},
		TakeoverEvents:        []rbdJournalEvent{{"write", 40 * k, 2 * k}}}
}

// rbdJournalTrimOrder is the journal object order of the trim plan: 4 KiB
// journal data objects, the smallest order librbd accepts
// (librbd/journal/CreateRequest.cc, rbd_journal_order in
// common/options/rbd.yaml.in at v20.2.4). An append to an object that
// already holds at least that many bytes is refused with -EOVERFLOW
// (cls/journal/cls_journal.cc journal_object_append), which is how an
// appender learns that an object set is full.
const rbdJournalTrimOrder = 12

// rbdJournalTrimPlanFor is the plan of the trimming sequence. The setup
// journals one small entry at each splay offset of object set 0 (three
// writes of at most 2 KiB and one whole-object discard), so that no setup
// entry fills an object. The eight Go writes of 3 KiB are entries 0 to 7 of
// the Go tag: with a 4 KiB object soft limit entries 0 to 3 fit in set 0,
// entry 4 finds journal object 0 full, and entries 4 to 7 go to object set
// 1, one per splay offset. The takeover write covers the start of the last
// Go extent, the entry that only the takeover's replay applies. The other
// fields are those of the ordinary plan; the trimming sequence does not use
// them.
func rbdJournalTrimPlanFor(token string) rbdJournalPlan {
	const k = 1 << 10
	p := rbdJournalPlanFor(token, false)
	p.JournalOrder = rbdJournalTrimOrder
	p.SetupEvents = []rbdJournalEvent{{"write", 0, 2 * k}, {"write", 72 * k, 2 * k}, {"write", 136 * k, 1 * k}, {"discard", 192 * k, 64 * k}}
	p.GoWrites = []rbdBaseExtent{{4 * k, 3 * k}, {12 * k, 3 * k}, {20 * k, 3 * k}, {28 * k, 3 * k}, {80 * k, 3 * k}, {88 * k, 3 * k}, {96 * k, 3 * k}, {104 * k, 3 * k}}
	p.TakeoverEvents = []rbdJournalEvent{{"write", 104 * k, 1 * k}}
	return p
}

func (p rbdJournalPlan) owned(token string) bool {
	return len(token) == 32 && (p.JournalOrder == 0 || p.JournalOrder == rbdJournalTrimOrder) && p.Pool == "ceph-msgr-rbd-"+token && p.BaseImage == "ceph-msgr-image-"+token && p.Image == "ceph-msgr-journal-"+token &&
		p.Order == 16 && p.Size == 256<<10 && p.Features == rbdJournalFeatures && p.OracleClient == "ceph-msgr-oracle-"+token[:8] &&
		p.GoClient == "ceph-msgr-mirror-"+token[:8] && len(p.SetupEvents) > 0 && len(p.WriteEvents) > 0 && len(p.GoWrites) > 0 &&
		len(p.ConcurrentOwnerEvents) > 0 && len(p.GoConcurrentWrites) > 0 && len(p.ConcurrentEvents) > 0 &&
		!slices.ContainsFunc(p.ConcurrentOwnerEvents, func(e rbdJournalEvent) bool { return e.Kind != "write" }) &&
		!slices.ContainsFunc(p.ConcurrentEvents, func(e rbdJournalEvent) bool { return e.Kind != "write" }) &&
		len(p.TakeoverEvents) > 0 && !slices.ContainsFunc(p.TakeoverEvents, func(e rbdJournalEvent) bool { return e.Kind != "write" }) && p.consumerOwned()
}

// The fixed native journal driver. The fixture passes only the token-bound
// plan and a closed action; the driver re-checks every name. librbd runs
// without its cache and with error-level stderr only. A read-write open
// takes the exclusive lock on the first write (or lock_acquire), which opens
// the journal, replays it and allocates a new local tag; closing flushes the
// commit position. Read-only opens take no lock and open no journal.
// Sources: pybind/rbd/rbd.pyx and pybind/rados/rados.pyx at v20.2.4;
// independent driver, no code copied.
//
//go:embed drivers/rbd_journal.py
var rbdJournalNativePythonBody string
var rbdJournalNativePython = rbdSharedText + rbdSharedPublish + rbdSharedWatchers + "\n" + rbdJournalNativePythonBody

type rbdJournalApplied struct {
	Phase      string `json:"phase"`
	Kind       string `json:"kind"`
	Offset     uint64 `json:"offset"`
	Length     uint64 `json:"length"`
	SHA256     string `json:"sha256"`
	StartedNS  int64  `json:"started_ns"`
	FinishedNS int64  `json:"finished_ns"`
}

type rbdJournalObject struct {
	Number uint64 `json:"number"`
	Object string `json:"object"`
	Exists bool   `json:"exists"`
	Size   uint64 `json:"size"`
	Offset uint64 `json:"offset"`
	SHA256 string `json:"sha256"`
}

type rbdJournalStat struct {
	Size       uint64 `json:"size"`
	ObjectSize uint64 `json:"obj_size"`
	Objects    uint64 `json:"num_objs"`
	Order      int    `json:"order"`
	Prefix     string `json:"block_name_prefix"`
}

type rbdJournalOwner struct {
	Mode  int    `json:"mode"`
	Owner string `json:"owner"`
}

// rbdJournalPhase is one published phase of the concurrent action: the
// native instance's lock ownership, lock owners and header watchers (empty
// once the image is closed) and the events of that phase.
type rbdJournalPhase struct {
	Phase           string              `json:"phase"`
	TimeNS          int64               `json:"time_ns"`
	IsOwner         bool                `json:"is_owner"`
	Owners          []rbdJournalOwner   `json:"owners"`
	Watchers        []rbdBaseWatcher    `json:"watchers"`
	WaitNS          int64               `json:"wait_ns,omitempty"`
	Events          []rbdJournalApplied `json:"events,omitempty"`
	AioReturnValues []int64             `json:"aio_return_values,omitempty"`
}

// rbdJournalCLI is one `rbd journal` command with its parsed output (the
// JSON of info and status, the entries and summary of inspect).
type rbdJournalCLI struct {
	Argv       []string        `json:"argv"`
	ReturnCode int             `json:"returncode"`
	Stdout     string          `json:"stdout"`
	Stderr     string          `json:"stderr"`
	ElapsedNS  int64           `json:"elapsed_ns"`
	Parsed     json.RawMessage `json:"parsed,omitempty"`
}

// rbdJournalNative is one complete journal-driver output; unknown fields are
// refused.
type rbdJournalNative struct {
	rbdNativeIdentity
	rbdImageHeader
	// JournalPoolID is the journal pool's ID when the plan names one.
	JournalPoolID  int64                  `json:"journal_pool_id,omitempty"`
	Image          string                 `json:"image"`
	StartedNS      int64                  `json:"started_ns"`
	FinishedNS     int64                  `json:"finished_ns"`
	JournalHeader  string                 `json:"journal_header"`
	JournalPrefix  string                 `json:"journal_prefix"`
	Stat           *rbdJournalStat        `json:"stat"`
	Flags          uint64                 `json:"flags"`
	Lockers        *rbdWriteLockers       `json:"lockers"`
	Watchers       []rbdBaseWatcher       `json:"watchers"`
	ClassCalls     []rbdWriteClassCall    `json:"class_calls"`
	JournalObjects []rbdJournalObject     `json:"journal_objects"`
	Info           *rbdJournalCLI         `json:"info"`
	Status         *rbdJournalCLI         `json:"status"`
	Inspect        *rbdJournalCLI         `json:"inspect,omitempty"`
	Blobs          map[string]rbdBaseBlob `json:"blobs"`
	OracleRegister *rbdWriteClassCall     `json:"oracle_register,omitempty"`
	// Split is the multi-PG setup's record of the image it kept: its
	// creation attempts, journal objects 0 and 1 (also 2 for four PGs), their hashes and PGs.
	Split *struct {
		Attempts int      `json:"attempts"`
		Objects  []string `json:"objects"`
		Hashes   []uint32 `json:"hashes"`
		PGs      []int    `json:"pgs"`
	} `json:"split,omitempty"`
	Events      []rbdJournalApplied   `json:"events,omitempty"`
	CloseNS     int64                 `json:"close_ns,omitempty"`
	AcquireNS   int64                 `json:"acquire_ns,omitempty"`
	Owner       *bool                 `json:"owner,omitempty"`
	Phases      []rbdJournalPhase     `json:"phases,omitempty"`
	AioReturns  []int64               `json:"aio_return_values,omitempty"`
	FinalWaitNS int64                 `json:"final_wait_ns,omitempty"`
	WriteNS     int64                 `json:"write_ns,omitempty"`
	ForceBreak  *rbdJournalForceBreak `json:"force_break,omitempty"`
	// The OSDMap blocklist after the action, and for the actions that may
	// break a lock also before it.
	BlocklistBefore *[]rbdLockBlocklistEntry `json:"blocklist_before,omitempty"`
	Blocklist       *[]rbdLockBlocklistEntry `json:"blocklist,omitempty"`
	// Boundary is the takeover's lock record and header watchers, listed
	// right before its first write.
	Boundary *rbdJournalBoundary `json:"boundary,omitempty"`
	// LockLog is the lock state machines' part of librbd's debug log of the
	// force-break and takeover actions.
	LockLog *rbdJournalLockLog `json:"lock_log,omitempty"`
	// Disconnect is the disconnect-oracle action's `rbd journal client
	// disconnect`.
	Disconnect *rbdJournalCLI `json:"disconnect,omitempty"`
	// TrimWait and TrimLog belong to the takeover of the trim plan: how long
	// the open image waited for its journal trimmer to raise the minimum
	// set, and that trimmer's debug lines. The producer of the consumer plan
	// keeps its trimmer's lines too, and its laggy-client lines in LaggyLog.
	TrimWait *rbdJournalTrimWait `json:"trim_wait,omitempty"`
	TrimLog  *rbdJournalTrimLog  `json:"trim_log,omitempty"`
	LaggyLog *rbdJournalTrimLog  `json:"laggy_log,omitempty"`
	// ProducePhases are the producer's published phases.
	ProducePhases []rbdJournalProducePhase `json:"phases_produce,omitempty"`
}

// rbdJournalTrimWait is the takeover's wait for the journal's minimum set to
// move, polled with `get_minimum_set` on the journal header.
type rbdJournalTrimWait struct {
	Polls      int    `json:"polls"`
	WaitedNS   int64  `json:"waited_ns"`
	MinimumSet uint64 `json:"minimum_set"`
	Moved      bool   `json:"moved"`
}

// rbdJournalTrimLines bounds the trimmer lines the driver keeps (TRIM_LINES),
// rbdJournalLaggyLines the laggy-client lines (LAGGY_LINES).
const (
	rbdJournalTrimLines  = 256
	rbdJournalLaggyLines = 16
)

// rbdJournalTrimLog is the journal/JournalTrimmer.cc part of the takeover's
// debug log, pointers removed; Matched counts every such line read.
type rbdJournalTrimLog struct {
	Matched   int  `json:"matched"`
	Truncated bool `json:"truncated"`
	Lines     []struct {
		Level int    `json:"level"`
		Text  string `json:"text"`
	} `json:"lines"`
}

func (w *rbdJournalTrimWait) valid() bool {
	return w != nil && w.Polls > 0 && w.WaitedNS >= 0 && w.Moved == (w.MinimumSet != 0)
}

func (l *rbdJournalTrimLog) valid() bool { return l.validWithin(rbdJournalTrimLines) }

func (l *rbdJournalTrimLog) validWithin(limit int) bool {
	if l == nil || l.Lines == nil || len(l.Lines) > limit || l.Matched < len(l.Lines) || !l.Truncated && l.Matched > len(l.Lines) {
		return false
	}
	for _, line := range l.Lines {
		if len(line.Text) > rbdJournalLockLogText || line.Level < -1 || line.Level > 30 {
			return false
		}
	}
	return true
}

// rbdJournalLockLogLines, rbdJournalLockLogText and rbdJournalLockLogBytes
// bound the lock log the driver keeps and the part of the file it reads
// (LOCK_LINES, LOCK_TEXT and LOCK_BYTES).
const (
	rbdJournalLockLogLines = 320
	rbdJournalLockLogText  = 240
	rbdJournalLockLogBytes = 64 << 20
)

// rbdJournalLockLog is the driver's filtered librbd debug log: the lines of
// librbd::ManagedLock, ExclusiveLock, managed_lock::AcquireRequest,
// managed_lock::BreakRequest and the ImageWatcher lines that mention a lock,
// in the order written, with pointers replaced by per-run ordinals. Matched
// counts every such line in the part the driver read, OverCap says that the
// file was longer than the driver reads (rbdJournalLockLogBytes), and
// Truncated says that some lines were not kept, either way.
type rbdJournalLockLog struct {
	Present   bool                    `json:"present"`
	Matched   int                     `json:"matched"`
	Truncated bool                    `json:"truncated"`
	OverCap   bool                    `json:"over_cap"`
	Lines     []rbdJournalLockLogLine `json:"lines"`
}

type rbdJournalLockLogLine struct {
	Level     int    `json:"level"`
	Component string `json:"component"`
	Text      string `json:"text"`
}

// valid checks the lock log's shape and bounds.
func (l *rbdJournalLockLog) valid() bool {
	if l == nil || l.Lines == nil || len(l.Lines) > rbdJournalLockLogLines || l.Matched < len(l.Lines) || l.Truncated != (l.OverCap || l.Matched > len(l.Lines)) || !l.Present && (l.Matched != 0 || l.OverCap) {
		return false
	}
	for _, line := range l.Lines {
		if !strings.HasPrefix(line.Component, "librbd::") || len(line.Component) > 64 || len(line.Text) > rbdJournalLockLogText || line.Level < -1 || line.Level > 30 {
			return false
		}
	}
	return true
}

// rbdJournalBoundary is what the takeover action lists after its open and
// before its first write: the lock record and the header watchers, its own
// watch included.
type rbdJournalBoundary struct {
	Lockers  *rbdWriteLockers `json:"lockers"`
	Watchers []rbdBaseWatcher `json:"watchers"`
}

// valid checks the boundary's shape: a lock record (possibly empty) and the
// listed watchers, among them at least the takeover's own.
func (b *rbdJournalBoundary) valid() bool {
	return b != nil && rbdLockLockersValid(b.Lockers) && b.Watchers != nil && len(b.Watchers) > 0 && rbdWriteWatchersValid(b.Watchers)
}

// rbdJournalForceBreak is the force-break action's own output: the lock
// owners, header watchers, lockers and blocklist it saw before lock_break,
// how long lock_break took, and the owners it lists afterwards.
type rbdJournalForceBreak struct {
	Owners          []rbdJournalOwner        `json:"owners"`
	WatchersBefore  []rbdBaseWatcher         `json:"watchers_before"`
	LockersBefore   *rbdWriteLockers         `json:"lockers_before"`
	BlocklistBefore *[]rbdLockBlocklistEntry `json:"blocklist_before"`
	BreakNS         int64                    `json:"break_ns"`
	OwnersAfter     []rbdJournalOwner        `json:"owners_after"`
	IsOwner         bool                     `json:"is_owner"`
}

// valid checks the force-break output: one owner, the lock record that
// names it, and no owner afterwards in the instance that broke it.
func (f *rbdJournalForceBreak) valid() bool {
	return f != nil && len(f.Owners) == 1 && f.Owners[0].Owner != "" && len(f.Owners[0].Owner) <= 128 && rbdWriteWatchersValid(f.WatchersBefore) &&
		rbdLockLockersValid(f.LockersBefore) && !f.LockersBefore.Empty && len(f.LockersBefore.Lockers) == 1 && f.LockersBefore.Lockers[0].Address == f.Owners[0].Owner &&
		rbdLockBlocklistValid(f.BlocklistBefore) && f.BreakNS > 0 && f.OwnersAfter != nil && len(f.OwnersAfter) == 0 && !f.IsOwner
}

// rbdJournalPhasesValid checks the concurrent action's phase list: every
// phase once and in order, the native instance owning the lock with its
// header watch registered after its own writes and after its queued aio
// writes completed, and nothing observed after the close.
func rbdJournalPhasesValid(phases []rbdJournalPhase, plan rbdJournalPlan) bool {
	if len(phases) != len(rbdJournalPhases) {
		return false
	}
	for i, p := range phases {
		ok := p.Phase == rbdJournalPhases[i] && p.TimeNS > 0 && len(p.Owners) <= 4 && rbdWriteWatchersValid(p.Watchers) && (i == 0 || p.TimeNS >= phases[i-1].TimeNS)
		switch p.Phase {
		case "owner":
			ok = ok && p.IsOwner && len(p.Watchers) > 0 && p.WaitNS == 0 && rbdJournalEventsValid(p.Events, "concurrent-owner", plan.ConcurrentOwnerEvents) && p.AioReturnValues == nil
		case "issued":
			ok = ok && p.WaitNS > 0 && len(p.Events) == len(plan.ConcurrentEvents) && p.AioReturnValues == nil
			for j, e := range p.Events {
				want := plan.ConcurrentEvents[min(j, len(plan.ConcurrentEvents)-1)]
				ok = ok && e.Phase == "concurrent" && e.Kind == want.Kind && e.Offset == want.Offset && e.Length == want.Length && len(e.SHA256) == 64 && e.StartedNS > 0 && e.FinishedNS == 0
			}
		case "completed":
			ok = ok && p.IsOwner && p.WaitNS == 0 && rbdJournalEventsValid(p.Events, "concurrent", plan.ConcurrentEvents) && len(p.AioReturnValues) == len(plan.ConcurrentEvents)
		case "closed":
			ok = ok && !p.IsOwner && len(p.Owners) == 0 && len(p.Watchers) == 0 && p.WaitNS > 0 && p.Events == nil && p.AioReturnValues == nil
		}
		if !ok {
			return false
		}
	}
	return true
}

func rbdJournalCLIValid(c *rbdJournalCLI, args ...string) bool {
	if c == nil {
		return false
	}
	want := append([]string{"--rbd_cache=false", "--log_to_stderr=false", "--err_to_stderr=true", "journal"}, args...)
	return slices.Equal(c.Argv, want) && c.ElapsedNS > 0 && len(c.Stdout) <= 65536 && len(c.Stderr) <= 4096 && (c.ReturnCode == 0) == (len(c.Parsed) != 0)
}

func rbdJournalEventsValid(applied []rbdJournalApplied, phase string, plan []rbdJournalEvent) bool {
	if len(applied) != len(plan) {
		return false
	}
	for i, a := range applied {
		e := plan[i]
		if a.Phase != phase || a.Kind != e.Kind || a.Offset != e.Offset || a.Length != e.Length || (e.Kind == "write") != (len(a.SHA256) == 64) ||
			e.Kind == "discard" && a.SHA256 != "" || a.StartedNS <= 0 || a.FinishedNS < a.StartedNS {
			return false
		}
	}
	return true
}

// decodeRBDJournalNative accepts exactly the shape of one admitted action
// for the owned plan. It checks structure only: which clients, positions,
// tags and entries each observation must show after the Go steps is the
// test's judgment, so a Go failure is reported by the test instead of
// stopping the control loop.
func decodeRBDJournalNative(action, token string, request int64, plan rbdJournalPlan, data []byte) (rbdJournalNative, error) {
	var result rbdJournalNative
	if err := decodeRBDResult("journal", data, &result); err != nil {
		return rbdJournalNative{}, err
	}
	if !result.matches(action, token, request, plan.Pool) || result.Image != plan.Image || result.StartedNS <= 0 || result.FinishedNS < result.StartedNS ||
		(plan.JournalPool != "") != (result.JournalPoolID > 0) || result.JournalPoolID == result.PoolID {
		return rbdJournalNative{}, errors.New("native RBD journal output identity differs")
	}
	s := result.Stat
	prefix := fmt.Sprintf("journal_data.%d.%s.", result.PoolID, result.ImageID)
	imageValid := s != nil && result.validHeader(plan.Features, s.Prefix) &&
		result.JournalHeader == "journal."+result.ImageID && result.JournalPrefix == prefix &&
		s.Order == plan.Order && s.ObjectSize == 1<<plan.Order && s.Size == plan.Size && s.Objects == plan.Size>>plan.Order
	if !imageValid {
		return rbdJournalNative{}, errors.New("native RBD journal image differs")
	}
	if !rbdLockLockersValid(result.Lockers) || !rbdWriteWatchersValid(result.Watchers) {
		return rbdJournalNative{}, errors.New("native RBD journal lockers or watchers differ")
	}
	if len(result.ClassCalls) != len(rbdJournalCalls) {
		return rbdJournalNative{}, errors.New("native RBD journal class calls differ")
	}
	for i, method := range rbdJournalCalls {
		if !rbdLockCallValid(&result.ClassCalls[i], result.JournalHeader, "journal", method) || len(result.ClassCalls[i].OutputHex) > 131072 {
			return rbdJournalNative{}, errors.New("native RBD journal class calls differ")
		}
	}
	objectsValid := len(result.JournalObjects) == plan.objects()
	offset := uint64(0)
	for i, o := range result.JournalObjects {
		objectsValid = objectsValid && o.Number == uint64(i) && o.Object == prefix+strconv.Itoa(i) && o.Offset == offset && o.Size <= rbdJournalObjectLimit &&
			(o.Exists && len(o.SHA256) == 64 || !o.Exists && o.Size == 0 && o.SHA256 == "")
		offset += o.Size
	}
	if !objectsValid {
		return rbdJournalNative{}, errors.New("native RBD journal objects differ")
	}
	blobsValid := len(result.Blobs) == len(rbdJournalBlobViews)
	for key := range rbdJournalBlobViews {
		blob, present := result.Blobs[key]
		blobsValid = blobsValid && present && blob.Name == rbdJournalBlobName(action, key) && blob.Length <= rbdBaseBlobLimit && len(blob.SHA256) == 64
	}
	blobsValid = blobsValid && result.Blobs["image_head"].Length == s.Size && result.Blobs["journal_objects"].Length == offset
	if !blobsValid {
		return rbdJournalNative{}, errors.New("native RBD journal blobs differ")
	}
	spec := plan.Pool + "/" + result.ImageID
	cliValid := rbdJournalCLIValid(result.Info, "info", "--format", "json", spec) && rbdJournalCLIValid(result.Status, "status", "--format", "json", spec)
	if rbdJournalInspected(action) {
		cliValid = cliValid && rbdJournalCLIValid(result.Inspect, "inspect", "--verbose", spec)
	} else {
		cliValid = cliValid && result.Inspect == nil
	}
	if !cliValid {
		return rbdJournalNative{}, errors.New("native RBD journal CLI output differs")
	}
	if err := result.validateAction(action, plan, spec); err != nil {
		return rbdJournalNative{}, err
	}
	if (action == "concurrent") != (result.Phases != nil) || action == "concurrent" && !rbdJournalPhasesValid(result.Phases, plan) ||
		(action == "produce") != (result.ProducePhases != nil) || action == "produce" && !rbdJournalProducePhasesValid(result.ProducePhases, plan, result.JournalHeader) {
		return rbdJournalNative{}, errors.New("native RBD journal phases differ")
	}
	return result, nil
}

// checkRBDJournalBlobs verifies that each published binary view of one
// action matches its receipt.
func checkRBDJournalBlobs(out, action string, blobs map[string]rbdBaseBlob) error {
	for key := range rbdJournalBlobViews {
		blob := blobs[key]
		name := rbdJournalBlobName(action, key)
		if err := checkNamedRBDBlob(out, "RBD journal", name, blob); err != nil {
			return err
		}
	}
	return nil
}

// rbdJournalNativeTimeout bounds one native journal action: image creation
// or I/O (the concurrent session waits at most 30 s for each of its three
// proceed signals and 60 s for its aio writes), then the observation with up
// to three `rbd journal` commands of at most 60 s each.
const rbdJournalNativeTimeout = (3*30 + 60 + 3*60 + 60) * time.Second

// rbdJournalProduceTimeout bounds the producer, which waits at most 60, 60
// and 90 s for its three states and 30 s for each of its three proceed
// signals, then observes the journal.
const rbdJournalProduceTimeout = (60 + 60 + 90 + 3*30 + 3*60 + 60) * time.Second

// rbdJournalActionTimeout is the bound of one native journal action.
func rbdJournalActionTimeout(action string) time.Duration {
	if action == "produce" {
		return rbdJournalProduceTimeout
	}
	return rbdJournalNativeTimeout
}

func (c *fixtureCluster) rbdJournalRunNative(ctx context.Context, action string, request int64) (*ceph.NativeCommandResult, rbdJournalNative, error) {
	x := c.rbdBase
	plan, err := json.Marshal(x.journalPlan)
	if err != nil {
		return nil, rbdJournalNative{}, err
	}
	argv := []string{"python3", "-c", rbdJournalNativePython, "client.rbd-base-native-" + x.token, action, x.token, strconv.FormatInt(request, 10), string(plan)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: rbdJournalActionTimeout(action), MaxStdout: rbdBaseJSONLimit, MaxStderr: 16 << 10, Label: "owned native RBD journal " + action}, x.native)
	if err != nil || !process.Complete() || process.ExitCode != 0 {
		return &process, rbdJournalNative{}, errors.Join(err, fmt.Errorf("native RBD journal %s did not complete (exit %d, timed out %v)", action, process.ExitCode, process.TimedOut))
	}
	native, err := decodeRBDJournalNative(action, x.token, request, x.journalPlan, bytes.TrimSpace(process.Stdout))
	return &process, native, err
}

// parseRBDJournalRequest admits <id> <ownership token> <action> where the
// action is the next one of the selected sequence (next is its index).
func parseRBDJournalRequest(actions, fields []string, token string, previousID int64, next int) (int64, string, error) {
	return parseOrderedRBDRequest("journal", actions, fields, token, previousID, next)
}

// rbdJournalTarget names the owned state one journal action changes.
func rbdJournalTarget(plan rbdJournalPlan, action string) string {
	switch action {
	case "setup":
		return plan.Image + ",journal-client:" + plan.OracleClient
	case "write":
		return plan.Image + ":native-write"
	case "inspect", "checkpoint":
		return plan.Image + ":journal-inspect"
	case "replay":
		return plan.Image + ":exclusive-lock,journal-replay"
	case "concurrent":
		return plan.Image + ":exclusive-lock-handoff,native-write,journal-replay"
	case "change-primary":
		if plan.JournalPool != "" {
			return plan.JournalPool + ":primary-temp,acting-primary"
		}
		return plan.Image + ":osd-out,acting-primary"
	case "force-break":
		return plan.Image + ":exclusive-lock-break,osd-blocklist"
	case "takeover":
		return plan.Image + ":exclusive-lock-break,osd-blocklist,journal-replay,native-write"
	case "advance-map":
		return plan.Pool + ":pool-flag-" + rbdLockAdvanceFlag + ",osdmap-epoch"
	case "fence":
		return plan.Image + ":osd-blocklist"
	case "align-primary":
		return plan.JournalPool + ":primary-temp,acting-primary"
	case "keep-up":
		return plan.Pool + ":osd-nodown"
	case "disconnect-oracle":
		return plan.Image + ",journal-client:" + plan.OracleClient + ":disconnected"
	case "produce":
		return plan.Image + ":exclusive-lock,native-write,journal-trim,journal-client:" + plan.GoClient + ":disconnected"
	}
	return plan.Image
}

// rbdJournalControl runs one native action of the closed journal sequence.
// The setup, write, inspect, checkpoint and replay actions are journaled as
// mutations, the observations as read-only actions. `advance-map` is the
// fixture's own OSDMap epoch advance and runs no driver.
func (c *fixtureCluster) rbdJournalControl(ctx context.Context, out string, fields []string) (resultErr error) {
	x := c.rbdBase
	if !c.profile.rbdBase || x == nil || x.out != out || x.setup == nil || x.native == nil || !x.plan.owned(x.token) || !x.journalPlan.owned(x.token) {
		return errors.New("invalid owned RBD journal control scope")
	}
	ctx, stop := context.WithTimeout(ctx, rbdJournalProduceTimeout+20*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &x.mu); err != nil {
		return err
	}
	defer x.mu.Unlock()
	if x.cleanupAttempted {
		return errors.New("RBD journal control requested after cleanup began")
	}
	id, action, err := parseRBDJournalRequest(rbdJournalActionsFor(c.profile), fields, x.token, x.journalLastRequestID, x.journalNext)
	if err != nil {
		return err
	}
	x.journalLastRequestID = id
	x.journalNext++
	started := time.Now()
	result := map[string]any{"source_commit": c.profile.release().Commit, "token": x.token, "request_id": id, "action": action, "plan": x.journalPlan}
	defer func() {
		result["elapsed_ms"] = time.Since(started).Milliseconds()
		result["observed_utc"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["complete"] = resultErr == nil
		if resultErr != nil {
			result["error"] = resultErr.Error()
		}
		resultErr = errors.Join(resultErr, writeMDSFreshJSON(out, "rbd-journal-"+action+".json", result))
	}()
	m, err := c.rbdBaseBeginAction("native-journal-"+action, rbdJournalTarget(x.journalPlan, action), id, rbdJournalReadOnly(action))
	result["mutation"] = m
	if err != nil {
		return err
	}
	return c.runJournalAction(ctx, action, id, out, result, m)
}
func (c *fixtureCluster) runJournalAction(ctx context.Context, action string, id int64, out string, result map[string]any, m *rbdBaseMutation) error {
	x := c.rbdBase
	if action == "change-primary" {
		// The fixture's own administrative commands, then the observation.
		if x.journalImageID == "" || x.poolID < 0 {
			return c.rbdBaseFinish(m, errors.New("the journaling image is unknown"))
		}
		pool, objects := x.plan.Pool, rbdJournalPrimaryObjects(x.poolID, x.journalImageID)
		ops := c.rbdJournalPrimaryOps()
		if c.profile.admits(capRBDJournalErasureHeldPrimaryChange) {
			pool, objects = x.journalPlan.JournalPool, objects[1:2]
			ops.primaryTemp = func(ctx context.Context, pgid string, replacement int) error {
				if x.group.secondPool == nil || !strings.HasPrefix(pgid, strconv.FormatInt(x.group.secondPool.ID, 10)+".") {
					return errors.New("primary override does not name the owned journal PG")
				}
				return c.installJournalPrimary(ctx, pgid, replacement, &x.journalPrimaryTemp)
			}
		}
		change, err := rbdJournalChangePrimary(ctx, pool, objects, ops)
		result["primary_change"] = change
		if err != nil {
			return c.rbdBaseFinish(m, err)
		}
	}
	if rbdJournalFencedAdmin(action) {
		// The fixture's own commands and reads of the fenced-hold and
		// pre-down restart sequences; no driver.
		key, receipt, err := c.rbdJournalFencedControl(ctx, action)
		if key != "" {
			result[key] = receipt
		}
		return c.rbdBaseFinish(m, err)
	}
	if rbdJournalHeldAdmin(action) {
		// The fixture's own reads of a held-request sequence; no driver.
		read, err := c.rbdJournalHeldControl(ctx, action)
		result["held"] = read
		return c.rbdBaseFinish(m, err)
	}
	if action == "advance-map" {
		// The fixture's own administrative commands only; the Go test's
		// observations follow as their own actions.
		pool := x.plan.Pool
		if c.profile.admits(capRBDJournalErasureHeldPrimaryChange) {
			pool = x.journalPlan.JournalPool
		}
		ops := c.rbdLockAdvanceOps(pool)
		if c.profile.admits(capRBDJournalHeldPrimaryChange) || c.profile.admits(capRBDJournalErasureHeldPrimaryChange) {
			// On three OSDs the samples are the old primary's, which holds
			// the append.
			moved := len(x.osdsMarkedOut) == 1 && x.osdsMarkedOut[0] == x.journalHeldPrimary
			if c.profile.admits(capRBDJournalErasureHeldPrimaryChange) {
				moved = x.journalPrimaryTemp != ""
			}
			if x.journalHeldPrimary < 0 || !moved {
				return c.rbdBaseFinish(m, errors.New("the held append's primary was not the one OSD marked out"))
			}
			held := x.journalHeldPrimary
			ops.osds = func(context.Context) ([]int, error) { return []int{held}, nil }
		}
		advance, err := rbdLockAdvanceMap(ctx, pool, ops)
		result["advance"] = advance
		return c.rbdBaseFinish(m, err)
	}
	return c.finishJournalNative(ctx, action, id, out, result, m)
}

func (c *fixtureCluster) finishJournalNative(ctx context.Context, action string, id int64, out string, result map[string]any, m *rbdBaseMutation) error {
	x := c.rbdBase
	process, native, err := c.rbdJournalRunNative(ctx, action, id)
	result["native_process"] = process
	if err == nil && native.PoolID != x.poolID {
		err = errors.New("native RBD journal action used another pool")
	}
	if err == nil {
		err = checkRBDJournalBlobs(out, action, native.Blobs)
	}
	for _, p := range native.ProducePhases {
		if err == nil {
			err = checkNamedRBDBlob(out, "RBD journal", rbdJournalProduceBlobName(p.Phase), p.Blob)
		}
	}
	if err != nil {
		return c.rbdBaseFinish(m, err)
	}
	result["native"] = native
	if action == "setup" {
		x.journalImageID = native.ImageID
	}
	// The Go lock owner of the owner-loss and forced-break sequences is
	// blocklisted by whoever breaks its lock; the cleanup removes that
	// entry.
	if action == "observe-locked" && (c.profile.admits(capRBDJournalOwnerLoss) || c.profile.admits(capRBDJournalForcedBreak) || c.profile.admits(capRBDJournalForcedBreakPending) ||
		c.profile.admits(capRBDJournalForcedBreakInflight) || c.profile.admits(capRBDJournalTrim) || c.profile.rbdJournalFencedSequence()) &&
		native.Lockers != nil {
		for _, l := range native.Lockers.Lockers {
			x.lockOwnerAddresses = append(x.lockOwnerAddresses, l.Address)
		}
	}
	return c.rbdBaseFinish(m, nil)
}

var _ = defineRequestControl("rbd-journal", frozenControlRank(15), (*fixtureCluster).rbdJournalControl)

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"rbd-journal-concurrent.json", "rbd-journal-state.json",
	"rbd-journal-advance-map.json",
	"rbd-journal-change-primary.json",
	"rbd-journal-checkpoint.json",
	"rbd-journal-consumer-results.json",
	"rbd-journal-dead-primary-outcome.json",
	"rbd-journal-dead-primary-results.json",
	"rbd-journal-disconnect-oracle.json",
	"rbd-journal-force-break.json",
	"rbd-journal-forced-break-inflight-outcome.json",
	"rbd-journal-forced-break-inflight-results.json",
	"rbd-journal-forced-break-pending-results.json",
	"rbd-journal-forced-break-results.json",
	"rbd-journal-held-primary-change-outcome.json",
	"rbd-journal-held-primary-change-results.json",
	"rbd-journal-inspect.json",
	"rbd-journal-lost-append-outcome.json",
	"rbd-journal-lost-append-results.json",
	"rbd-journal-observe-answered.json",
	"rbd-journal-observe-appended.json",
	"rbd-journal-observe-committed.json",
	"rbd-journal-observe-fenced.json",
	"rbd-journal-observe-held.json",
	"rbd-journal-observe-locked.json",
	"rbd-journal-observe-new-connection.json",
	"rbd-journal-observe-pending.json",
	"rbd-journal-observe-placed.json",
	"rbd-journal-observe-primary-back.json",
	"rbd-journal-observe-primary-lost.json",
	"rbd-journal-observe-recorded.json",
	"rbd-journal-observe-registered.json",
	"rbd-journal-observe-restarted.json",
	"rbd-journal-observe-resubmitted.json",
	"rbd-journal-observe-settled.json",
	"rbd-journal-owner-loss-outcome.json",
	"rbd-journal-owner-loss-results.json",
	"rbd-journal-pending-hold-outcome.json",
	"rbd-journal-pending-hold-results.json",
	"rbd-journal-primary-change-outcome.json",
	"rbd-journal-primary-change-results.json",
	"rbd-journal-primary-restart-outcome.json",
	"rbd-journal-primary-restart-results.json",
	"rbd-journal-erasure-dead-primary-outcome.json",
	"rbd-journal-erasure-dead-primary-results.json",
	"rbd-journal-erasure-held-primary-change-outcome.json",
	"rbd-journal-erasure-held-primary-change-results.json",
	"rbd-journal-erasure-pending-hold-outcome.json",
	"rbd-journal-erasure-pending-hold-results.json",
	"rbd-journal-produce.json",
	"rbd-journal-replay.json",
	"rbd-journal-replica-hold-outcome.json",
	"rbd-journal-replica-hold-results.json",
	"rbd-journal-results.json",
	"rbd-journal-setup.json",
	"rbd-journal-takeover.json",
	"rbd-journal-trim-results.json",
	"rbd-journal-write.json",
)

// Record the intent before sending the command. Cleanup must also cover
// the case in which only the acknowledgement was lost.
func (c *fixtureCluster) installJournalPrimary(ctx context.Context, pgid string, osd int, owned *string) error {
	set, err := c.rbdJournalReadPrimaryTemp(ctx, pgid)
	if err != nil {
		return err
	}
	if set {
		return fmt.Errorf("owned journal PG %s already has a primary override", pgid)
	}
	*owned = pgid
	if err := c.rbdBaseJournal(); err != nil {
		return err
	}
	_, err = c.cephCommand(ctx, "osd", "primary-temp", pgid, strconv.Itoa(osd))
	return err
}

func (result *rbdJournalNative) validateAction(action string, plan rbdJournalPlan, spec string) error {
	aioValid := (action == "concurrent") == (result.AioReturns != nil) && (action == "concurrent" || action == "produce") == (result.FinalWaitNS > 0)
	if !aioValid {
		return fmt.Errorf("native RBD journal %s: invalid asynchronous returns or final wait", action)
	}
	laggyValid := (action == "produce") == (result.LaggyLog != nil) &&
		(action != "produce" || plan.consumer() && result.LaggyLog.validWithin(rbdJournalLaggyLines))
	if !laggyValid {
		return fmt.Errorf("native RBD journal %s: invalid producer log", action)
	}
	setupValid := (action == "setup" && plan.JournalSplitPGs > 0) == (result.Split != nil) &&
		(result.Split == nil || result.Split.Attempts >= 1 && result.Split.Attempts <= rbdJournalSplitTries && len(result.Split.Objects) == rbdJournalSplitObjects(plan.JournalSplitPGs) &&
			len(result.Split.Hashes) == len(result.Split.Objects) && len(result.Split.PGs) == len(result.Split.Objects)) && (action == "setup") == (result.OracleRegister != nil) && (action == "replay" || action == "takeover") == (result.Owner != nil) && (action == "replay") == (result.AcquireNS > 0)
	if !setupValid {
		return fmt.Errorf("native RBD journal %s: invalid split, registration or owner", action)
	}
	forceBreakValid := (action == "takeover") == (result.WriteNS > 0) && (action == "force-break") == (result.ForceBreak != nil) && (action != "force-break" || result.ForceBreak.valid())
	if !forceBreakValid {
		return fmt.Errorf("native RBD journal %s: invalid write timing or force break", action)
	}
	blocklistValid := rbdJournalBlocklisted(action) == (result.Blocklist != nil) && (!rbdJournalBlocklisted(action) || rbdLockBlocklistValid(result.Blocklist))
	if !blocklistValid {
		return fmt.Errorf("native RBD journal %s: invalid blocklist", action)
	}
	priorBlocklistValid := (action == "takeover") == (result.BlocklistBefore != nil) && (action != "takeover" || rbdLockBlocklistValid(result.BlocklistBefore))
	if !priorBlocklistValid {
		return fmt.Errorf("native RBD journal %s: invalid initial blocklist", action)
	}
	boundaryValid := (action == "takeover") == (result.Boundary != nil) && (action != "takeover" || result.Boundary.valid())
	if !boundaryValid {
		return fmt.Errorf("native RBD journal %s: invalid takeover boundary", action)
	}
	lockLogValid := rbdJournalLockLogged(action) == (result.LockLog != nil) && (!rbdJournalLockLogged(action) || result.LockLog.valid())
	if !lockLogValid {
		return fmt.Errorf("native RBD journal %s: invalid lock log", action)
	}
	disconnectValid := (action == "disconnect-oracle") == (result.Disconnect != nil) &&
		(action != "disconnect-oracle" || rbdJournalCLIValid(result.Disconnect, "client", "disconnect", "--client-id", plan.OracleClient, spec))
	if !disconnectValid {
		return fmt.Errorf("native RBD journal %s: invalid disconnect", action)
	}
	trimmed, logged := action == "takeover" && plan.JournalOrder != 0, action == "produce" && plan.JournalOrder != 0
	trimValid := trimmed == (result.TrimWait != nil) && (trimmed || logged) == (result.TrimLog != nil) && (!trimmed || result.TrimWait.valid()) && (!trimmed && !logged || result.TrimLog.valid())
	if !trimValid {
		return fmt.Errorf("native RBD journal %s: invalid trim wait or log", action)
	}
	if result.OracleRegister != nil && (!rbdLockCallValid(result.OracleRegister, result.JournalHeader, "journal", "client_register") || result.OracleRegister.Code != 0) {
		return errors.New("native RBD journal registration failed")
	}
	var actionValid bool
	switch action {
	case "setup":
		actionValid = rbdJournalEventsValid(result.Events, "setup", plan.SetupEvents) && result.CloseNS > 0
	case "write":
		actionValid = rbdJournalEventsValid(result.Events, "write", plan.WriteEvents) && result.CloseNS > 0
	case "replay":
		actionValid = result.Events == nil && result.CloseNS > 0
	case "takeover":
		actionValid = rbdJournalEventsValid(result.Events, "takeover", plan.TakeoverEvents) && result.CloseNS > 0
	case "produce":
		produced := min(len(plan.ProduceEvents), len(result.Events))
		actionValid = rbdJournalEventsValid(result.Events[:produced], "produce", plan.ProduceEvents) && rbdJournalEventsValid(result.Events[produced:], "laggy", plan.LaggyEvents) &&
			result.CloseNS > 0
	case "concurrent":
		owner := min(len(plan.ConcurrentOwnerEvents), len(result.Events))
		actionValid = rbdJournalEventsValid(result.Events[:owner], "concurrent-owner", plan.ConcurrentOwnerEvents) &&
			rbdJournalEventsValid(result.Events[owner:], "concurrent", plan.ConcurrentEvents) && result.CloseNS > 0 &&
			len(result.AioReturns) == len(plan.ConcurrentEvents) && result.FinalWaitNS > 0
	default:
		actionValid = result.Events == nil && result.CloseNS == 0
	}
	if !actionValid {
		return fmt.Errorf("native RBD journal %s events or close timing differ", action)
	}
	return nil
}
