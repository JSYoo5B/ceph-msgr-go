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
// of their own with rbdJournalSplitPGs PGs, replicated (size 3) or
// erasure-coded (k=2, m=1), on the three BlueStore OSDs, while the image and
// journal headers stay in the owned pool. The native setup creates the
// journaling image until journal objects 0 and 1 hash to different PGs of
// that pool (it removes a rejected image before the next try, at most
// rbdJournalSplitTries times; no Go request has been sent then), so that
// entries 0 and 1 of the Go lock owner are held in two PGs at once:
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
//     operations in flight of its own primary.
//   - the fenced sequence's `fence` covers PG B as well, recording the
//     epoch of each PG's own map once it had the fenced one.
//
// What the reads mean is the test's to judge.

// rbdJournalSplitPGs is the multi-PG journal pool's PG count, and
// rbdJournalSplitTries bounds the native setup's image creations.
const (
	rbdJournalSplitPGs   = 2
	rbdJournalSplitTries = 16
)

var capRBDJournalMultiPGHold = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-hold",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG replicated pool, with two appends held in two PGs led by different OSDs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalErasureMultiPGHold = defineExclusiveCapability(fixtureRBD, "rbd-journal-erasure-multi-pg-hold",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG erasure-coded pool, with two appends held in two PGs led by different OSDs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalMultiPGFenced = defineExclusiveCapability(fixtureRBD, "rbd-journal-multi-pg-fenced",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG replicated pool, with the lock owner blocklisted while two appends are held in two PGs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

var capRBDJournalErasureMultiPGFenced = defineExclusiveCapability(fixtureRBD, "rbd-journal-erasure-multi-pg-fenced",
	"run one test alone on a fresh three-OSD RBD fixture whose journal data objects are in a two-PG erasure-coded pool, with the lock owner blocklisted while two appends are held in two PGs",
	"RBD=1 OSD_REPLICAS=3 OSD_STORE=bluestore", nil)

// rbdJournalMultiPG says whether the profile selects a multi-PG journal
// sequence, rbdJournalMultiPGErasure one on the erasure-coded pool and
// rbdJournalMultiPGFenced a fenced one.
func (p profile) rbdJournalMultiPG() bool {
	return p.declares(capRBDJournalMultiPGHold) || p.declares(capRBDJournalErasureMultiPGHold) || p.rbdJournalMultiPGFenced()
}

func (p profile) rbdJournalMultiPGErasure() bool {
	return p.declares(capRBDJournalErasureMultiPGHold) || p.declares(capRBDJournalErasureMultiPGFenced)
}

func (p profile) rbdJournalMultiPGFenced() bool {
	return p.declares(capRBDJournalMultiPGFenced) || p.declares(capRBDJournalErasureMultiPGFenced)
}

// The two sequences: the replica hold's and the fenced hold's, with both
// alignments before the placement read.
var (
	rbdJournalMultiPGHoldActions   = []string{"setup", "observe-locked", "align-primary", "split-primary", "observe-placed", "observe-held", "observe-settled", "observe-answered", "replay"}
	rbdJournalMultiPGFencedActions = []string{"setup", "observe-locked", "align-primary", "split-primary", "observe-placed", "observe-held", "fence", "observe-settled", "observe-fenced",
		"replay"}
)

// rbdJournalMultiPGActionsFor returns the profile's multi-PG sequence, or
// nil.
func rbdJournalMultiPGActionsFor(p profile) []string {
	switch {
	case p.admits(capRBDJournalMultiPGHold) || p.admits(capRBDJournalErasureMultiPGHold):
		return rbdJournalMultiPGHoldActions
	case p.admits(capRBDJournalMultiPGFenced) || p.admits(capRBDJournalErasureMultiPGFenced):
		return rbdJournalMultiPGFencedActions
	}
	return nil
}

// rbdJournalSecondObject is journal object 1, the one PG B leads.
func rbdJournalSecondObject(poolID int64, imageID string) string {
	return fmt.Sprintf("journal_data.%d.%s.1", poolID, imageID)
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
