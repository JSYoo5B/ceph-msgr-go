package integration_test

import (
	"os"
	"strings"
	"testing"
)

// The driver and the claim tests use the same schedule. Ordinary lost
// appends, primary changes and owner loss share the checkpoint judge.
// Erasure variants keep their own names for evidence and pool selection.
type rbdJournalScenario struct {
	stages, order                 []string
	claims                        func(*rbdJournalLostAppendRecord, string) []string
	held, fenced, erasure         bool
	holds                         []string
	pgs                           int
	restart, beforeDown, rollback bool
	between, spread, lockPaused   bool
}

func rbdJournalScenarioFor(variant string) rbdJournalScenario {
	var s rbdJournalScenario
	switch variant {
	case rbdJournalVariantLostAppend:
		s.stages, s.order = rbdJournalLostAppendStages, rbdJournalLostAppendOrder
	case rbdJournalVariantPrimaryChange:
		s.stages, s.order = rbdJournalPrimaryChangeStages, rbdJournalPrimaryChangeOrder
	case rbdJournalVariantOwnerLoss:
		s.stages, s.order = rbdJournalOwnerLossStages, rbdJournalOwnerLossOrder
	case rbdJournalVariantForcedBreak:
		s.stages, s.order = rbdJournalForcedBreakStages, rbdJournalForcedBreakOrder
		s.claims = rbdJournalForcedBreakClaims
	case rbdJournalVariantForcedBreakPending:
		s.stages, s.order = rbdJournalForcedPendingStages, rbdJournalForcedPendingOrder
		s.claims = rbdJournalForcedPendingClaims
	case rbdJournalVariantForcedBreakInflight:
		s.stages, s.order = rbdJournalForcedInflightStages, rbdJournalForcedInflightOrder
		s.claims = rbdJournalForcedInflightClaims
	case rbdJournalVariantTrim:
		s.stages, s.order = rbdJournalTrimStages, rbdJournalTrimOrder
		s.claims = rbdJournalTrimClaims
	case rbdJournalVariantConsumer:
		s.stages, s.order = rbdJournalConsumerStages, rbdJournalConsumerOrder
		s.claims = rbdJournalConsumerClaims
	default:
		return rbdJournalHeldScenario(variant)
	}
	return s
}

func rbdJournalHeldScenario(variant string) rbdJournalScenario {
	s := rbdJournalScenario{held: true, erasure: rbdJournalErasure(variant), pgs: 1, claims: rbdJournalHeldClaims}
	switch rbdJournalHeldMode(variant) {
	case rbdJournalVariantReplicaHold:
		s.stages, s.order = rbdJournalReplicaHoldStages, rbdJournalReplicaHoldOrder
	case rbdJournalVariantHeldPrimaryChange:
		s.stages, s.order = rbdJournalHeldChangeStages, rbdJournalHeldChangeOrder
	case rbdJournalVariantDeadPrimary:
		s.stages, s.order = rbdJournalDeadPrimaryStages, rbdJournalDeadPrimaryOrder
	case rbdJournalVariantFencedHold:
		s.stages, s.order = rbdJournalFencedPlan(variant)
		s.fenced = true
	case rbdJournalVariantPendingHold:
		s.stages, s.order = rbdJournalPendingHoldStages, rbdJournalPendingHoldOrder
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldSubOps, rbdJournalHoldSubOps}
	case rbdJournalVariantPrimaryRestart:
		s.stages, s.order = rbdJournalPrimaryRestartStages, rbdJournalPrimaryRestartOrder
		s.restart = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldMap}
	case rbdJournalVariantPrimaryRestartBeforeDown:
		s.stages, s.order = rbdJournalPrimaryRestartBeforeDownStages, rbdJournalPrimaryRestartBeforeDownOrder
		s.restart = true
		s.beforeDown = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldMap}
	case rbdJournalVariantRollback:
		s.stages, s.order = rbdJournalPrimaryRestartBeforeDownStages, rbdJournalRollbackOrder
		s.restart = true
		s.beforeDown = true
		s.rollback = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldMap}
	case rbdJournalVariantFencedPendingHold:
		s.stages, s.order = rbdJournalFencedPendingPlan(variant)
		s.fenced = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldSubOps, rbdJournalHoldSubOps}
	case rbdJournalVariantFencedBetween:
		s.stages, s.order = rbdJournalFencedBetweenPlan(variant)
		s.fenced = true
		s.between = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldFenced}
	case rbdJournalVariantFencedSpread:
		s.stages, s.order = rbdJournalFencedPendingHoldStages, rbdJournalFencedSpreadOrder
		s.fenced = true
		s.spread = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldRefused}
	case rbdJournalVariantMultiPGHold:
		s.stages, s.order = rbdJournalMultiPGHoldStages, rbdJournalMultiPGHoldOrder
		s.pgs = 2
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldSubOps}
	case rbdJournalVariantMultiPGFenced:
		s.stages, s.order = rbdJournalFencedPendingHoldStages, rbdJournalMultiPGFencedOrder
		s.pgs = 2
		s.fenced = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldSubOps}
	case rbdJournalVariantMultiPGThree:
		s.stages, s.order = rbdJournalMultiPGHoldStages, rbdJournalMultiPGThreeOrder
		s.pgs = 3
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldSubOps, rbdJournalHoldUnread}
	case rbdJournalVariantMultiPGThreeFenced:
		s.stages, s.order = rbdJournalFencedPendingHoldStages, rbdJournalMultiPGThreeFencedOrder
		s.pgs = 3
		s.fenced = true
		s.holds = []string{rbdJournalHoldSubOps, rbdJournalHoldSubOps, rbdJournalHoldUnread}
	case rbdJournalVariantMultiPGLockPaused:
		s.stages, s.order = rbdJournalMultiPGHoldStages, rbdJournalMultiPGHoldOrder
		s.pgs = 2
		s.lockPaused = true
		s.holds = []string{rbdJournalHoldUnread, rbdJournalHoldSubOps}
	default:
		return rbdJournalScenario{claims: rbdJournalHeldClaims}
	}
	return s
}

func rbdJournalHeldPlan(variant string) (stages, order []string) {
	s := rbdJournalHeldScenario(variant)
	return s.stages, s.order
}

func rbdJournalMultiPGThreeMode(variant string) bool {
	return rbdJournalHeldScenario(variant).pgs == 3
}

func rbdJournalMultiPGFencedMode(variant string) bool {
	s := rbdJournalHeldScenario(variant)
	return s.pgs > 1 && s.fenced
}

func rbdJournalErasure(variant string) bool {
	return strings.HasPrefix(variant, "erasure-")
}

func rbdJournalHeldMode(variant string) string {
	if variant == rbdJournalVariantErasureHold {
		return rbdJournalVariantReplicaHold
	}
	return strings.TrimPrefix(variant, "erasure-")
}

func (r *rbdJournalLostAppendRecord) initVariant(variant string, s rbdJournalScenario, pool string, poolID int64) {
	switch variant {
	case rbdJournalVariantPrimaryChange:
		r.PrimaryChange = &rbdJournalPrimaryChange{}
	case rbdJournalVariantOwnerLoss:
		r.OwnerLoss = &rbdJournalOwnerLoss{}
	case rbdJournalVariantConsumer:
		r.Consumer = &rbdJournalConsumer{}
	case rbdJournalVariantForcedBreak, rbdJournalVariantForcedBreakPending, rbdJournalVariantForcedBreakInflight, rbdJournalVariantTrim:
		r.OwnerLoss = &rbdJournalOwnerLoss{Forced: true}
		switch variant {
		case rbdJournalVariantForcedBreakPending:
			r.ForcedPending = &rbdJournalForcedPending{}
		case rbdJournalVariantForcedBreakInflight:
			r.Inflight = &rbdJournalForcedInflight{}
		case rbdJournalVariantTrim:
			r.Trim = &rbdJournalTrim{}
		}
	default:
		if s.held {
			r.Held = &rbdJournalHeld{Mode: variant, Replica: -1}
			if s.separatePool() {
				r.Held.JournalPool, r.Held.JournalPoolID = pool, poolID
			}
		}
	}
}

// Reconstruct the variant from the saved evidence, including in claim tests.
func (r *rbdJournalLostAppendRecord) scenario() rbdJournalScenario {
	switch {
	case r.Consumer != nil:
		return rbdJournalScenarioFor(rbdJournalVariantConsumer)
	case r.Held != nil:
		return rbdJournalHeldScenario(r.Held.Mode)
	case r.Trim != nil:
		return rbdJournalScenarioFor(rbdJournalVariantTrim)
	case r.Inflight != nil:
		return rbdJournalScenarioFor(rbdJournalVariantForcedBreakInflight)
	case r.ForcedPending != nil:
		return rbdJournalScenarioFor(rbdJournalVariantForcedBreakPending)
	case r.PrimaryChange != nil:
		return rbdJournalScenarioFor(rbdJournalVariantPrimaryChange)
	case r.OwnerLoss != nil && r.OwnerLoss.Forced:
		return rbdJournalScenarioFor(rbdJournalVariantForcedBreak)
	case r.OwnerLoss != nil:
		return rbdJournalScenarioFor(rbdJournalVariantOwnerLoss)
	}
	return rbdJournalScenarioFor(rbdJournalVariantLostAppend)
}

func (s rbdJournalScenario) separatePool() bool { return s.erasure || s.pgs > 1 }

// Fenced EC and multi-PG placements may override the acting primary.
func (s rbdJournalScenario) primaryOverride() bool { return s.erasure && s.fenced || s.pgs > 1 }

func (spec rbdJournalScenario) fixture(t *testing.T, variant string) (dir string, oracle nativeRBDOracle, journalPool string, journalPoolID int64) {
	t.Helper()
	dir = os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if nativeProfile().RBD != "1" || nativeProfile().OSD != "1" || dir == "" {
		t.Skip("requires the opt-in disposable RBD fixture (CEPH_MSGR_TEST_RBD=1) under its exact selector")
	}
	if (variant == rbdJournalVariantPrimaryChange || spec.held) && !nativeProfile().blueStore("3") {
		t.Skip("requires the RBD fixture on three replicated BlueStore OSDs")
	}
	oracle = readRBDOracle(t, dir, spec.separatePool())
	// Only journal data objects use the separate pool.
	journalPool, journalPoolID = oracle.Plan.Pool, oracle.Pool.ID
	if p := oracle.SecondPool; spec.separatePool() {
		if spec.erasure != strings.Contains(","+p.FlagNames+",", ",ec_overwrites,") {
			t.Fatal("native RBD journal pool flags differ", p)
		}
		journalPool, journalPoolID = p.Name, p.ID
	} else if p != nil {
		t.Fatal("native RBD oracle names a second pool for a journal variant without one", p)
	}
	return
}
