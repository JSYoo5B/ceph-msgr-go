package integration_test

import (
	"testing"
)

func TestErasureRemappedTargetOn(t *testing.T) {
	for _, kind := range []recoveryTarget{asyncRecoveryTarget, backfillTarget} {
		o, origin := remappedTargetObservation(kind)
		if err := o.remappedTargetOn(origin, 1, 27, kind); err != nil {
			t.Fatal(kind.name, err)
		}
		states := []string{"active+undersized+degraded+remapped"}
		if kind.waiting != "" {
			states = append(states, "active+"+kind.waiting+"+undersized+degraded+remapped")
		}
		for _, state := range states {
			o, _ := remappedTargetObservation(kind)
			o.Query.State = state
			if err := o.remappedTargetOn(origin, 1, 27, kind); err != nil {
				t.Error(kind.name, state, err)
			}
		}
		other := backfillTarget
		if kind == backfillTarget {
			other = asyncRecoveryTarget
		}
		for name, change := range map[string]func(*pgIntervalObservation){
			"no pg_temp": func(o *pgIntervalObservation) { o.Before.PGTemp, o.After.PGTemp = false, false },
			"another hole": func(o *pgIntervalObservation) {
				o.Before.Acting, o.After.Acting = []int32{3, 2, crushItemNone, 0}, []int32{3, 2, crushItemNone, 0}
			},
			"holed up set":       func(o *pgIntervalObservation) { o.Before.Up, o.After.Up = o.Before.Acting, o.Before.Acting },
			"another primary":    func(o *pgIntervalObservation) { o.Before.PrimaryID, o.After.PrimaryID = 1, 1 },
			"moved around query": func(o *pgIntervalObservation) { o.After.Epoch = 32 },
			"no target":          func(o *pgIntervalObservation) { o.Query.AsyncRecoveryTargets, o.Query.BackfillTargets = nil, nil },
			"another target":     func(o *pgIntervalObservation) { own, _ := kind.targets(o.Query); own[0] = "1(2)" },
			"the other kind": func(o *pgIntervalObservation) {
				o.Query.AsyncRecoveryTargets, o.Query.BackfillTargets = o.Query.BackfillTargets, o.Query.AsyncRecoveryTargets
			},
			"both kinds": func(o *pgIntervalObservation) {
				o.Query.AsyncRecoveryTargets, o.Query.BackfillTargets = []string{"2(1)"}, []string{"2(1)"}
			},
			"two targets": func(o *pgIntervalObservation) {
				o.Query.AsyncRecoveryTargets = append(o.Query.AsyncRecoveryTargets, "1(2)")
				o.Query.BackfillTargets = append(o.Query.BackfillTargets, "1(2)")
			},
			"clean": func(o *pgIntervalObservation) { o.Query.State = "active+clean" },
			"peered": func(o *pgIntervalObservation) {
				o.Query.State = "peered+" + kind.state + "+undersized+degraded+remapped"
			},
			"the other wait": func(o *pgIntervalObservation) {
				o.Query.State = "active+" + other.state + "+undersized+degraded+remapped"
			},
			"acting with the shard": func(o *pgIntervalObservation) { o.Query.Acting = origin.Acting },
			"old interval":          func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 27 },
			"primary behind":        func(o *pgIntervalObservation) { o.Query.Epoch = 30 },
			"another shard's info":  func(o *pgIntervalObservation) { o.Query.Info = pgIntervalInfo{PGID: "3.7s2", Shard: 2} },
		} {
			o, _ := remappedTargetObservation(kind)
			change(&o)
			if err := o.remappedTargetOn(origin, 1, 27, kind); err == nil {
				t.Error(kind.name, "accepted", name)
			}
		}
		o, _ = remappedTargetObservation(kind)
		if err := o.remappedTargetOn(origin, 0, 27, kind); err == nil {
			t.Error(kind.name, "the primary's position accepted as a target")
		}
	}
}
