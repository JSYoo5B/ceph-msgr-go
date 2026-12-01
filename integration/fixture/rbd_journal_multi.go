package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The multi-PG journal sequences put the journal's data objects in a pool
// of their own, replicated (size 3) or erasure-coded (k=2, m=1), on the
// three BlueStore OSDs, while the image and journal headers stay in the
// owned pool. The pool has two PGs, or four in the three-PG sequences. The
// native setup creates the journaling image until journal objects 0 and 1,
// and 2 in the three-PG sequences, hash to different PGs of that pool (it
// removes a rejected image before the next try, at most
// rbdJournalSplitTries times; no Go request has been sent then), so that
// entries 0 and 1 (and 2) of the Go lock owner are held in two (three) PGs
// at once:
//
//   - `align-primary` makes the PG of journal object 0 (A) led by the image
//     header's primary H, as in the erasure fenced hold, and the new
//     `split-primary` keeps the PG of journal object 1 (B) led apart from H,
//     as in the erasure fenced spread; each issues one `osd primary-temp`
//     only when CRUSH did not already place it so (every member keeps its
//     slot). The test pauses the third OSD, a member of both PGs and the
//     primary of neither.
//   - observe-placed, observe-held and observe-settled read both PGs: the
//     receipt's own fields are PG A's, and Second is PG B's, with the
//     operations in flight of its own primary. On the erasure-coded pool a
//     PG's new primary has no cached stripe of its journal object, so its
//     append may first read the partial stripe from the paused shard; after
//     rbdJournalHeldErasureRead observe-held also settles on an append
//     listed at "started" with no sub-write.
//   - the fenced sequence's `fence` covers PG B as well, recording the
//     epoch of each PG's own map once it had the fenced one.
//   - the three-PG sequences' `third-primary` makes the PG of journal
//     object 2 (C) led by the OSD that leads neither A nor B, the member the
//     test pauses, with one `osd primary-temp` only when CRUSH did not
//     already place it so; observe-placed and observe-settled read PG C as
//     Third with its query, and observe-held reads only its placement and
//     the OSDMap, since its primary is paused and answers no query.
//   - the three-PG fenced sequence is the three-PG sequence with the fenced
//     sequence's `fence` while the three appends are held; the fence covers
//     PG B as well, and not PG C, whose primary is paused and answers no
//     query until it is resumed.
//   - the lock-paused sequence is the two-PG hold with the image header's
//     primary H paused instead of the third OSD: H leads PG A, so its
//     observe-held read of PG A is the placement and the OSDMap only, as PG
//     C's is in the three-PG sequences.
//
// What the reads mean is the test's to judge.

// rbdJournalSplitTries bounds the native setup's image creations.
const rbdJournalSplitTries = 16

// rbdJournalSplitPGs is the multi-PG journal pool's PG count for the
// profile: four in the three-PG sequences, two in the other multi-PG ones,
// 0 for every other profile.
func (p profile) rbdJournalSplitPGs() int {
	switch {
	case p.rbdJournalMultiPGThree():
		return 4
	case p.rbdJournalMultiPG():
		return 2
	}
	return 0
}

// rbdJournalSplitObjects is the number of journal objects the native setup
// splits across a pool of pgs PGs.
func rbdJournalSplitObjects(pgs int) int {
	switch pgs {
	case 2:
		return 2
	case 4:
		return 3
	}
	return 0
}

var capRBDJournalMultiPGHold = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-hold",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG replicated pool, with two appends held in two PGs led by different OSDs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalErasureMultiPGHold = defineExclusiveCapability(fixtureRBD, "rbd-journal-erasure-multi-pg-hold",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG erasure-coded pool, with two appends held in two PGs led by different OSDs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalMultiPGFenced = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-fenced",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG replicated pool, with the lock owner blocklisted while two appends are held in two PGs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalMultiPGThree = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-three",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a four-PG replicated pool, with three appends held in three PGs, one led by the paused OSD",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalErasureMultiPGThree = defineExclusiveCapability(fixtureRBD, "rbd-journal-erasure-multi-pg-three",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a four-PG erasure-coded pool, with three appends held in three PGs, one led by the paused OSD",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalMultiPGThreeFenced = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-three-fenced",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a four-PG replicated pool, with the lock owner blocklisted while three appends are held in three PGs, one led by the paused OSD",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalMultiPGLockPaused = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-lock-paused",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG replicated pool, with two appends held in two PGs while the image header's primary, PG A's, is paused",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalErasureMultiPGFenced = defineExclusiveCapability(fixtureRBD, "rbd-journal-erasure-multi-pg-fenced",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG erasure-coded pool, with the lock owner blocklisted while two appends are held in two PGs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

// rbdJournalMultiPG says whether the profile selects a multi-PG journal
// sequence, rbdJournalMultiPGErasure one on the erasure-coded pool,
// rbdJournalMultiPGFenced a fenced one and rbdJournalMultiPGThree a three-PG
// one.
func (p profile) rbdJournalMultiPG() bool {
	return p.declares(capRBDJournalMultiPGHold) || p.declares(capRBDJournalErasureMultiPGHold) || p.rbdJournalMultiPGFenced() || p.rbdJournalMultiPGThree() ||
		p.rbdJournalMultiPGLockPaused()
}

func (p profile) rbdJournalMultiPGErasure() bool {
	return p.declares(capRBDJournalErasureMultiPGHold) || p.declares(capRBDJournalErasureMultiPGFenced) || p.declares(capRBDJournalErasureMultiPGThree)
}

func (p profile) rbdJournalMultiPGThree() bool {
	return p.declares(capRBDJournalMultiPGThree) || p.declares(capRBDJournalErasureMultiPGThree) || p.declares(capRBDJournalMultiPGThreeFenced)
}

func (p profile) rbdJournalMultiPGFenced() bool {
	return p.declares(capRBDJournalMultiPGFenced) || p.declares(capRBDJournalErasureMultiPGFenced) || p.declares(capRBDJournalMultiPGThreeFenced)
}

// rbdJournalMultiPGLockPaused says whether the profile selects the
// lock-paused sequence, whose paused member is PG A's primary.
func (p profile) rbdJournalMultiPGLockPaused() bool {
	return p.declares(capRBDJournalMultiPGLockPaused)
}

// The two sequences: the replica hold's and the fenced hold's, with both
// alignments before the placement read.
var (
	rbdJournalMultiPGHoldActions   = []string{"setup", "observe-locked", "align-primary", "split-primary", "observe-placed", "observe-held", "observe-settled", "observe-answered", "replay"}
	rbdJournalMultiPGFencedActions = []string{"setup", "observe-locked", "align-primary", "split-primary", "observe-placed", "observe-held", "fence", "observe-settled", "observe-fenced",
		"replay"}
	rbdJournalMultiPGThreeActions = []string{"setup", "observe-locked", "align-primary", "split-primary", "third-primary", "observe-placed", "observe-held", "observe-settled",
		"observe-answered", "replay"}
	rbdJournalMultiPGThreeFencedActions = []string{"setup", "observe-locked", "align-primary", "split-primary", "third-primary", "observe-placed", "observe-held", "fence",
		"observe-settled", "observe-fenced", "replay"}
)

// rbdJournalMultiPGActionsFor returns the profile's multi-PG sequence, or
// nil.
func rbdJournalMultiPGActionsFor(p profile) []string {
	switch {
	case p.admits(capRBDJournalMultiPGHold) || p.admits(capRBDJournalErasureMultiPGHold) || p.admits(capRBDJournalMultiPGLockPaused):
		return rbdJournalMultiPGHoldActions
	case p.admits(capRBDJournalMultiPGFenced) || p.admits(capRBDJournalErasureMultiPGFenced):
		return rbdJournalMultiPGFencedActions
	case p.admits(capRBDJournalMultiPGThree) || p.admits(capRBDJournalErasureMultiPGThree):
		return rbdJournalMultiPGThreeActions
	case p.admits(capRBDJournalMultiPGThreeFenced):
		return rbdJournalMultiPGThreeFencedActions
	}
	return nil
}

// rbdJournalSecondObject is journal object 1, the one PG B leads, and
// rbdJournalThirdObject journal object 2, PG C's.
func rbdJournalSecondObject(poolID int64, imageID string) string {
	return fmt.Sprintf("journal_data.%d.%s.1", poolID, imageID)
}

func rbdJournalThirdObject(poolID int64, imageID string) string {
	return fmt.Sprintf("journal_data.%d.%s.2", poolID, imageID)
}

// rbdJournalSplitPrimary is `split-primary`: PG B led apart from the image
// header's primary, one override at most, recorded for the cleanup.
func (c *fixtureCluster) rbdJournalSplitPrimary(ctx context.Context) (rbdJournalAlign, error) {
	x := c.rbdBase
	if !c.profile.rbdJournalMultiPG() || x.journalPlan.JournalPool == "" {
		return rbdJournalAlign{}, errors.New("the split has no multi-PG journal pool")
	}
	held := c.rbdJournalHeldOps()
	ops := rbdJournalAlignOps{place: held.place, query: held.query, bound: 30 * time.Second, pause: 200 * time.Millisecond,
		primaryTemp: func(ctx context.Context, pgid string, osd int) error {
			if x.group.secondPool == nil || !c.rbdJournalOwnedJournalPG(pgid) || pgid == x.journalPrimaryTemp {
				return errors.New("primary override does not name the owned journal PG B")
			}
			set, err := c.rbdJournalReadPrimaryTemp(ctx, pgid)
			if err != nil {
				return err
			}
			if set {
				return errors.New("owned journal PG B already has a primary override")
			}
			// Recorded before the command, so that the cleanup removes it
			// whatever the command's outcome.
			x.journalPrimaryTempSecond = pgid
			if err := c.rbdBaseJournal(); err != nil {
				return err
			}
			_, err = c.cluster.Ceph(ctx, "osd", "primary-temp", pgid, strconv.Itoa(osd))
			return err
		}}
	objects := rbdJournalPrimaryObjects(x.poolID, x.journalImageID)
	return rbdJournalAlignPrimary(ctx, x.plan.Pool, x.journalPlan.JournalPool, objects[0], rbdJournalSecondObject(x.poolID, x.journalImageID), true, ops)
}

// rbdJournalThirdPrimary is `third-primary`: PG C led by the member that
// leads neither PG A, the header's primary's, nor PG B, as split-primary
// left them; one override at most, recorded for the cleanup.
func (c *fixtureCluster) rbdJournalThirdPrimary(ctx context.Context) (rbdJournalAlign, error) {
	x := c.rbdBase
	if !c.profile.rbdJournalMultiPGThree() || x.journalPlan.JournalPool == "" {
		return rbdJournalAlign{}, errors.New("the third PG has no three-PG journal pool")
	}
	held := c.rbdJournalHeldOps()
	second, err := held.place(ctx, rbdJournalSecondObject(x.poolID, x.journalImageID))
	if err != nil {
		return rbdJournalAlign{}, err
	}
	ops := rbdJournalAlignOps{place: held.place, query: held.query, bound: 30 * time.Second, pause: 200 * time.Millisecond,
		primaryTemp: func(ctx context.Context, pgid string, osd int) error {
			if x.group.secondPool == nil || !c.rbdJournalOwnedJournalPG(pgid) || pgid == x.journalPrimaryTemp || pgid == x.journalPrimaryTempSecond {
				return errors.New("primary override does not name the owned journal PG C")
			}
			set, err := c.rbdJournalReadPrimaryTemp(ctx, pgid)
			if err != nil {
				return err
			}
			if set {
				return errors.New("owned journal PG C already has a primary override")
			}
			// Recorded before the command, so that the cleanup removes it
			// whatever the command's outcome.
			x.journalPrimaryTempThird = pgid
			if err := c.rbdBaseJournal(); err != nil {
				return err
			}
			_, err = c.cluster.Ceph(ctx, "osd", "primary-temp", pgid, strconv.Itoa(osd))
			return err
		}}
	objects := rbdJournalPrimaryObjects(x.poolID, x.journalImageID)
	return rbdJournalAlignPrimaryTo(ctx, x.plan.Pool, x.journalPlan.JournalPool, objects[0], rbdJournalThirdObject(x.poolID, x.journalImageID),
		func(header, before rbdJournalPlacement) int {
			for _, member := range before.Acting {
				if member != header.ActingPrimary && member != second.ActingPrimary {
					return member
				}
			}
			return -1
		}, ops)
}

// rbdJournalHeldThird is a three-PG sequence's read of PG C for one
// held-request observation. Its primary is the paused member during
// observe-held, so that read is its placement and the OSDMap only: no query
// and no operations, which a paused OSD does not answer.
func (c *fixtureCluster) rbdJournalHeldThird(ctx context.Context, action string) (*rbdJournalHeldRead, error) {
	x := c.rbdBase
	object := rbdJournalThirdObject(x.poolID, x.journalImageID)
	ops := c.rbdJournalHeldOps()
	if action != "observe-held" {
		read, err := rbdJournalHeldObserve(ctx, action, []string{object}, rbdJournalHeldWait{osd: -1}, ops)
		return &read, err
	}
	return rbdJournalHeldPlacementOnly(ctx, object, ops)
}

// rbdJournalHeldPlacementOnly is the observe-held read of a PG whose
// primary is the paused member: the object's placement and the OSDMap's
// epoch with its down OSDs, no query and no operations.
func rbdJournalHeldPlacementOnly(ctx context.Context, object string, ops rbdJournalHeldOps) (*rbdJournalHeldRead, error) {
	started := time.Now()
	read := &rbdJournalHeldRead{Objects: []rbdJournalPlacement{}, OSD: -1, Ops: []rbdJournalHeldOp{}, Down: []int{}, Settled: true, Polls: 1}
	defer func() { read.ElapsedMS = time.Since(started).Milliseconds() }()
	p, err := ops.place(ctx, object)
	if err != nil {
		return read, err
	}
	read.Objects, read.PGID = append(read.Objects, p), p.PGID
	read.Epoch, read.Down, err = ops.down(ctx)
	return read, err
}

// rbdJournalOwnedJournalPG says whether pgid is a PG of the owned journal
// pool.
func (c *fixtureCluster) rbdJournalOwnedJournalPG(pgid string) bool {
	x := c.rbdBase
	return x.group.secondPool != nil && strings.HasPrefix(pgid, strconv.FormatInt(x.group.secondPool.ID, 10)+".")
}

// rbdJournalHeldSecond is a multi-PG sequence's read of PG B for one
// held-request observation, its operations those of PG B's primary.
func (c *fixtureCluster) rbdJournalHeldSecond(ctx context.Context, action string) (*rbdJournalHeldRead, error) {
	x := c.rbdBase
	object := rbdJournalSecondObject(x.poolID, x.journalImageID)
	wait := rbdJournalHeldWait{osd: -1}
	if action == "observe-held" {
		wait.osd, wait.ops = x.journalHeldSecondPrimary, []rbdJournalHeldAwait{{object, true}}
		if c.profile.rbdJournalMultiPGErasure() {
			wait.readAfter = rbdJournalHeldErasureRead
		}
	}
	read, err := rbdJournalHeldObserve(ctx, action, []string{object}, wait, c.rbdJournalHeldOps())
	if err == nil && action == "observe-placed" {
		x.journalHeldSecondPrimary = read.Objects[0].ActingPrimary
		if slices.Contains([]int{-1, x.journalHeldPrimary}, x.journalHeldSecondPrimary) {
			err = errors.New("PG B is not led apart from PG A")
		}
	}
	return &read, err
}
