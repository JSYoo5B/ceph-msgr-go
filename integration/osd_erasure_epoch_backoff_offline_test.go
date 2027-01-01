package integration_test

import (
	"slices"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestPGPeeredUnderAndActiveUnder(t *testing.T) {
	seen, origin := replacedState(31, "undersized+degraded+peered", 3)
	if err := seen.peeredUnder(origin, []int{3}, 27); err != nil {
		t.Fatal("peered PG under the replacement without shard 3 refused:", err)
	}
	both := func(edit func(*osdFixtureOracle)) func(*pgIntervalObservation) {
		return func(o *pgIntervalObservation) { edit(o.Before); edit(o.After) }
	}
	for name, edit := range map[string]func(*pgIntervalObservation){
		"active":           func(o *pgIntervalObservation) { o.Query.State = "active+undersized+degraded" },
		"remapped":         func(o *pgIntervalObservation) { o.Query.State = "undersized+peered+remapped" },
		"no pg_temp":       both(func(p *osdFixtureOracle) { p.PGTemp = false }),
		"another primary":  both(func(p *osdFixtureOracle) { p.ID, p.PrimaryID, p.Shard = 2, 2, 1 }),
		"placement moved":  func(o *pgIntervalObservation) { o.After.Epoch = 32 },
		"other shard":      func(o *pgIntervalObservation) { o.Query.Info.PGID, o.Query.Info.Shard = "3.7s1", 1 },
		"old interval":     func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 27 },
		"primary behind":   func(o *pgIntervalObservation) { o.Query.Epoch = 30 },
		"query on old set": func(o *pgIntervalObservation) { o.Query.Acting = slices.Clone(origin.Acting) },
	} {
		changed, _ := replacedState(31, "undersized+degraded+peered", 3)
		edit(&changed)
		if err := changed.peeredUnder(origin, []int{3}, 27); err == nil {
			t.Error("observation accepted:", name)
		}
	}
	for name, holes := range map[string][]int{"none": nil, "the primary": {2}, "an empty position": {0}, "repeated": {3, 3}} {
		if err := seen.peeredUnder(origin, holes, 27); err == nil {
			t.Error("positions accepted:", name)
		}
	}
	healthy := origin
	healthy.PGTemp = false
	if err := seen.peeredUnder(healthy, []int{3}, 27); err == nil {
		t.Error("an origin without a pg_temp accepted")
	}

	active, _ := replacedState(34, "active+undersized+degraded")
	if err := active.activeUnder(origin, 30); err != nil {
		t.Fatal("active PG under the replacement refused:", err)
	}
	for name, edit := range map[string]func(*pgIntervalObservation){
		"peered":          func(o *pgIntervalObservation) { o.Query.State = "undersized+degraded+peered" },
		"clean":           func(o *pgIntervalObservation) { o.Query.State = "active+clean" },
		"a hole":          both(func(p *osdFixtureOracle) { p.Up[3], p.Acting[3] = crushItemNone, crushItemNone }),
		"another address": both(func(p *osdFixtureOracle) { p.Address = "v2:192.0.2.9:6800/1" }),
		"old interval":    func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 30 },
		"not started":     func(o *pgIntervalObservation) { o.Query.LastEpochStarted = 30 },
	} {
		changed, _ := replacedState(34, "active+undersized+degraded")
		edit(&changed)
		if err := changed.activeUnder(origin, 30); err == nil {
			t.Error("observation accepted:", name)
		}
	}
}

func TestPGDegradedOn(t *testing.T) {
	_, route := pgIntervalChange()
	observe := func(state string) pgIntervalObservation {
		o, _ := pgStateObservation(30, state)
		return o
	}
	for _, state := range []string{"active+recovery_wait+degraded", "active+degraded", "active+recovering+degraded"} {
		if err := observe(state).degradedOn(route, 27); err != nil {
			t.Errorf("%s refused: %v", state, err)
		}
	}
	for name, edit := range map[string]func(*pgIntervalObservation){
		"clean":           func(o *pgIntervalObservation) { o.Query.State = "active+clean" },
		"backfilling":     func(o *pgIntervalObservation) { o.Query.State = "active+backfilling+degraded" },
		"undersized":      func(o *pgIntervalObservation) { o.Query.State = "active+undersized+degraded" },
		"a hole":          func(o *pgIntervalObservation) { o.Before.Acting[3], o.After.Acting[3] = crushItemNone, crushItemNone },
		"a pg_temp":       func(o *pgIntervalObservation) { o.Before.PGTemp, o.After.PGTemp = true, true },
		"old interval":    func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 27 },
		"recorded epoch":  func(o *pgIntervalObservation) { o.Before.Epoch, o.After.Epoch = 25, 25 },
		"placement moved": func(o *pgIntervalObservation) { o.After.Epoch = 31 },
	} {
		changed := observe("active+recovery_wait+degraded")
		edit(&changed)
		if err := changed.degradedOn(route, 27); err == nil {
			t.Error("observation accepted:", name)
		}
	}
}

func TestCheckObjectBackoff(t *testing.T) {
	_, route := pgIntervalChange()
	head := cephosd.PGCursor{Object: route.Name, Snap: cephosd.NoSnap, Hash: route.Hash, Pool: route.Pool, Raw: []byte{1, 2, 3}}
	event := osd.BackoffEvent{Op: cephosd.BackoffBlock, Pool: uint64(route.Pool), Seed: route.PG, Shard: route.Shard, ID: 4, Begin: head, End: head,
		Source: osd.Target{ID: route.ID}, GlobalID: 9, SessionGeneration: 1, RawFront: []byte{1}}
	if err := checkObjectBackoff(event, cephosd.BackoffBlock, route, 9); err != nil {
		t.Fatal("object BLOCK refused:", err)
	}
	for name, edit := range map[string]func(*osd.BackoffEvent){
		"unblock":       func(e *osd.BackoffEvent) { e.Op = cephosd.BackoffUnblock },
		"another shard": func(e *osd.BackoffEvent) { e.Shard = 2 },
		"another OSD":   func(e *osd.BackoffEvent) { e.Source.ID = 1 },
		"another name":  func(e *osd.BackoffEvent) { e.End.Object = "other" },
		"a snapshot":    func(e *osd.BackoffEvent) { e.Begin.Snap = 4 },
		"a range":       func(e *osd.BackoffEvent) { e.End.Raw = []byte{1, 2, 4} },
		"another hash":  func(e *osd.BackoffEvent) { e.Begin.Hash++ },
		"the maximum":   func(e *osd.BackoffEvent) { e.End.Max = true },
	} {
		changed := event
		edit(&changed)
		if err := checkObjectBackoff(changed, cephosd.BackoffBlock, route, 9); err == nil {
			t.Error("event accepted:", name)
		}
	}
}
