package integration_test

import (
	"reflect"
	"slices"
	"strconv"
	"testing"
)

func TestCheckPGReplaced(t *testing.T) {
	receipt, route := pgReplacedObservation()
	if lead, err := checkPGReplaced(receipt, route, []int{1}, 24); err != nil || lead != 2 {
		t.Fatal("active PG under the first parity shard refused:", lead, err)
	}
	if got := primaryFirstOrder(4, []int{1}); !slices.Equal(got, []int{0, 2, 3, 1}) {
		t.Fatal("primary-first order of k=2,m=2:", got)
	}
	if got := primaryFirstOrder(6, []int{1, 2, 3}); !slices.Equal(got, []int{0, 4, 5, 1, 2, 3}) {
		t.Fatal("primary-first order of k=4,m=2:", got)
	}
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"undersized only":                   func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+undersized" },
		"another token order":               func(r *pgIntervalReceipt) { r.Observation.Query.State = "undersized+degraded+active" },
		"interval at the placement's epoch": func(r *pgIntervalReceipt) { r.Observation.Query.SameIntervalSince = 28 },
		"primary ahead":                     func(r *pgIntervalReceipt) { r.Observation.Query.Epoch = 29 },
	} {
		changed, _ := pgReplacedObservation()
		edit(&changed)
		if _, err := checkPGReplaced(changed, route, []int{1}, 24); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	if _, err := checkPGReplaced(receipt, route, []int{1}, 25); err != nil {
		t.Error("recorded interval that started at the recorded epoch refused:", err)
	}
	both := func(edit func(*osdFixtureOracle)) func(*pgIntervalReceipt) {
		return func(r *pgIntervalReceipt) {
			edit(r.Observation.Before)
			edit(r.Observation.After)
		}
	}
	lead := func(osd int32, shard int8) func(*pgIntervalReceipt) {
		return func(r *pgIntervalReceipt) {
			both(func(p *osdFixtureOracle) { p.ID, p.PrimaryID, p.Shard = osd, osd, shard })(r)
			r.Observation.Query.Info.PGID, r.Observation.Query.Info.Shard = "3.7s"+strconv.Itoa(int(shard)), int(shard)
		}
	}
	sets := func(set []int32) func(*pgIntervalReceipt) {
		return func(r *pgIntervalReceipt) {
			both(func(p *osdFixtureOracle) { p.Up, p.Acting = slices.Clone(set), slices.Clone(set) })(r)
			r.Observation.Query.Up, r.Observation.Query.Acting = slices.Clone(set), slices.Clone(set)
		}
	}
	full := []int32{3, 2, 1, 0}
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"not settled":                   func(r *pgIntervalReceipt) { r.Settled = false },
		"a recorded failure":            func(r *pgIntervalReceipt) { r.Failures = []string{"the primary reports peering"} },
		"an absent receipt":             func(r *pgIntervalReceipt) { r.Action = "absent" },
		"a command was sent":            func(r *pgIntervalReceipt) { r.CommandSent = true },
		"no placement":                  func(r *pgIntervalReceipt) { r.Observation.Before = nil },
		"placement moved":               func(r *pgIntervalReceipt) { r.Observation.After.Epoch = 29 },
		"the left-out shard leads":      lead(2, 1),
		"the second parity shard leads": lead(0, 3),
		"no pg_temp":                    both(func(p *osdFixtureOracle) { p.PGTemp = false }),
		"the original address":          both(func(p *osdFixtureOracle) { p.Address = route.Address }),
		"no address":                    both(func(p *osdFixtureOracle) { p.Address = "" }),
		"target is not the primary":     both(func(p *osdFixtureOracle) { p.ID = 0 }),
		"the primary still acting":      sets(full),
		"another position is empty":     sets([]int32{3, crushItemNone, 1, 0}),
		"two positions are empty":       sets([]int32{crushItemNone, 2, crushItemNone, 0}),
		"another OSD took the position": sets([]int32{4, 2, 1, 0}),
		"only the up set has the hole":  both(func(p *osdFixtureOracle) { p.Acting = slices.Clone(full) }),
		"the same epoch":                both(func(p *osdFixtureOracle) { p.Epoch = 25 }),
		"another PG":                    both(func(p *osdFixtureOracle) { p.PGID = "3.6" }),
		"another min_size":              both(func(p *osdFixtureOracle) { p.MinSize = 2 }),
		"query refused":                 func(r *pgIntervalReceipt) { r.Observation.Code = -11 },
		"no query":                      func(r *pgIntervalReceipt) { r.Observation.Query = nil },
		"unknown":                       func(r *pgIntervalReceipt) { r.Observation.Query.State = "unknown" },
		"peering":                       func(r *pgIntervalReceipt) { r.Observation.Query.State = "peering" },
		"clean":                         func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+clean" },
		"remapped":                      func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+undersized+remapped" },
		"primary's acting is complete":  func(r *pgIntervalReceipt) { r.Observation.Query.Acting = slices.Clone(full) },
		"answered for the old shard":    func(r *pgIntervalReceipt) { r.Observation.Query.Info.PGID = "3.7s0" },
		"answered with another shard":   func(r *pgIntervalReceipt) { r.Observation.Query.Info.Shard = 3 },
		"the recorded interval": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 24, 25
		},
		"an interval after the placement": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 29, 29
		},
		"not started in its interval":  func(r *pgIntervalReceipt) { r.Observation.Query.LastEpochStarted = 25 },
		"primary behind the placement": func(r *pgIntervalReceipt) { r.Observation.Query.Epoch = 27 },
	} {
		changed, _ := pgReplacedObservation()
		edit(&changed)
		if _, err := checkPGReplaced(changed, route, []int{1}, 24); err == nil {
			t.Error("observation accepted:", name)
		}
	}
	for name, c := range map[string]struct {
		nonprimary []int
		since      uint32
		edit       func(*osdFixtureOracle)
	}{
		"no nonprimary shards":            {nonprimary: nil, since: 24, edit: nil},
		"more than the map counts":        {nonprimary: []int{1, 2}, since: 24, edit: nil},
		"the primary's shard":             {nonprimary: []int{0}, since: 24, edit: nil},
		"no recorded interval":            {nonprimary: []int{1}, since: 0, edit: nil},
		"an interval after the placement": {nonprimary: []int{1}, since: 26, edit: nil},
		"a recorded hole": {nonprimary: []int{1}, since: 24, edit: func(p *osdFixtureOracle) {
			p.Up, p.Acting = []int32{3, crushItemNone, 1, 0}, []int32{3, crushItemNone, 1, 0}
		}},
		"recorded under a pg_temp":       {nonprimary: []int{1}, since: 24, edit: func(p *osdFixtureOracle) { p.PGTemp = true }},
		"recorded off its primary":       {nonprimary: []int{1}, since: 24, edit: func(p *osdFixtureOracle) { p.ID = 0 }},
		"recorded primary off its shard": {nonprimary: []int{1}, since: 24, edit: func(p *osdFixtureOracle) { p.Shard = 1 }},
		"only nonprimary shards remain": {nonprimary: []int{1, 2, 3}, since: 24, edit: func(p *osdFixtureOracle) {
			p.Nonprimary = 3
		}},
	} {
		origin := route
		if c.edit != nil {
			c.edit(&origin)
		}
		if _, err := checkPGReplaced(receipt, origin, c.nonprimary, c.since); err == nil {
			t.Error("request accepted:", name)
		}
	}

	// The restarted primary: the same placement under a new address only.
	seen := route
	seen.Address, seen.Epoch = "v2:192.0.2.7:6800/9", 32
	want := route
	want.Address = seen.Address
	if back, ok := restarted(route, seen); !ok || !reflect.DeepEqual(back, want) {
		t.Fatal("restarted primary not adopted:", back, ok)
	}
	for name, edit := range map[string]func(*osdFixtureOracle){
		"the same address":    func(p *osdFixtureOracle) { p.Address = route.Address },
		"no address":          func(p *osdFixtureOracle) { p.Address = "" },
		"another primary":     func(p *osdFixtureOracle) { p.PrimaryID, p.ID = 1, 1 },
		"target not primary":  func(p *osdFixtureOracle) { p.ID = 1 },
		"the replacement led": func(p *osdFixtureOracle) { p.PrimaryID, p.ID, p.Shard = 1, 1, 2 },
	} {
		changed := seen
		edit(&changed)
		if back, ok := restarted(route, changed); ok || !reflect.DeepEqual(back, route) {
			t.Error("restart accepted:", name)
		}
	}
}

// TestReobserveReplaced covers the later observations of the PG under the
// replacement primary: a sample from a primary behind the placement's epoch
// is retried, never accepted, and a confirmed change of interval or of the
// replacement fails at once.
func TestReobserveReplaced(t *testing.T) {
	accepted, route := pgReplacedObservation()
	held := func(epoch uint32) pgIntervalReceipt {
		r, _ := pgReplacedObservation()
		r.Observation.Before.Epoch, r.Observation.After.Epoch, r.Observation.Query.Epoch = epoch, epoch, epoch
		return r
	}
	edited := func(r pgIntervalReceipt, edit func(*pgIntervalReceipt)) pgIntervalReceipt {
		edit(&r)
		return r
	}
	// The MON published epoch 29 with the PG's sets unchanged, and the
	// replacement still answered from epoch 28. The oracle refuses it.
	lagging := func(interval uint32) pgIntervalReceipt {
		return edited(held(29), func(r *pgIntervalReceipt) {
			r.Observation.Query.Epoch, r.Observation.Query.SameIntervalSince = 28, interval
			r.Settled, r.Failures = false, []string{"the primary is at map epoch 28, behind the placement's epoch"}
		})
	}
	recorded := func(r pgIntervalReceipt) pgIntervalReceipt {
		return edited(r, func(r *pgIntervalReceipt) {
			r.Observation.Query.Info.PartialWrites = []shardPartialWrite{{Shard: 1, From: "28'3", To: "28'3"}}
		})
	}
	readdressed := func(r *pgIntervalReceipt) {
		r.Observation.Before.Address, r.Observation.After.Address = "v2:192.0.2.8:6800/4", "v2:192.0.2.8:6800/4"
	}
	// The second parity shard's OSD leads a later interval: the map no
	// longer names the accepted replacement.
	another := edited(held(30), func(r *pgIntervalReceipt) {
		for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
			p.ID, p.PrimaryID, p.Shard, p.Address = 0, 0, 3, "v2:192.0.2.9:6800/5"
		}
		r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 30, 30
		r.Observation.Query.Info.PGID, r.Observation.Query.Info.Shard = "3.7s3", 3
	})
	// The original primary is back in a later interval.
	back := edited(held(30), func(r *pgIntervalReceipt) {
		full := []int32{3, 2, 1, 0}
		for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
			p.Up, p.Acting, p.PGTemp, p.ID, p.PrimaryID, p.Shard = slices.Clone(full), slices.Clone(full), false, 3, 3, 0
		}
		q := r.Observation.Query
		q.State, q.Up, q.Acting, q.SameIntervalSince, q.LastEpochStarted = "active+clean", slices.Clone(full), slices.Clone(full), 30, 30
		q.Info.PGID, q.Info.Shard = "3.7s0", 0
	})
	hasRecords := func(r pgIntervalReceipt) bool { return len(r.Observation.Query.Info.PartialWrites) == 1 }
	for name, c := range map[string]struct {
		samples []pgIntervalReceipt
		want    func(pgIntervalReceipt) bool
		attempt int
		ok      bool
	}{
		"held at once":                          {samples: []pgIntervalReceipt{held(28)}, want: anyHeld, attempt: 1, ok: true},
		"held at a newer epoch":                 {samples: []pgIntervalReceipt{held(29)}, want: anyHeld, attempt: 1, ok: true},
		"lagging, then held":                    {samples: []pgIntervalReceipt{lagging(27), lagging(27), held(29)}, want: anyHeld, attempt: 3, ok: true},
		"lagging, then the records":             {samples: []pgIntervalReceipt{held(28), lagging(27), recorded(held(29))}, want: hasRecords, attempt: 3, ok: true},
		"another address, lagging, then held":   {samples: []pgIntervalReceipt{edited(lagging(27), readdressed), held(29)}, want: anyHeld, attempt: 2, ok: true},
		"persistent lag":                        {samples: []pgIntervalReceipt{lagging(27), lagging(27), lagging(27), lagging(27)}, want: anyHeld, attempt: 4, ok: false},
		"the records never appear":              {samples: []pgIntervalReceipt{held(28), held(28), held(28), held(28)}, want: hasRecords, attempt: 4, ok: false},
		"the replacement under another address": {samples: []pgIntervalReceipt{edited(held(29), readdressed), held(29)}, want: anyHeld, attempt: 1, ok: false},
		"another replacement":                   {samples: []pgIntervalReceipt{another, held(30)}, want: anyHeld, attempt: 1, ok: false},
		"lagging, then another replacement":     {samples: []pgIntervalReceipt{lagging(27), another}, want: anyHeld, attempt: 2, ok: false},
		"a later interval, lagging":             {samples: []pgIntervalReceipt{lagging(29), held(29)}, want: anyHeld, attempt: 1, ok: false},
		"the original primary back":             {samples: []pgIntervalReceipt{back, held(30)}, want: anyHeld, attempt: 1, ok: false},
		"lagging, then peering": {samples: []pgIntervalReceipt{lagging(27), edited(held(29), func(r *pgIntervalReceipt) { r.Observation.Query.State = "peering" }), held(29)},
			want: anyHeld, attempt: 2, ok: false},
	} {
		next := 0
		observe := func() (pgIntervalReceipt, error) {
			r := c.samples[min(next, len(c.samples)-1)]
			next++
			return r, checkPGStillReplaced(r, accepted, route, []int{1}, 24)
		}
		seen, attempt, err := reobserveInterval(accepted, 4, 0, observe, c.want)
		if (err == nil) != c.ok || attempt != c.attempt || next != c.attempt {
			t.Errorf("%s: attempt %d after %d observations, error %v; want attempt %d, accepted %t", name, attempt, next, err, c.attempt, c.ok)
			continue
		}
		if c.ok {
			if err := checkPGStillReplaced(seen, accepted, route, []int{1}, 24); err != nil || seen.Observation.Query.SameIntervalSince != 27 {
				t.Errorf("%s: returned an observation that is not held in the interval since 27: %v", name, err)
			}
		}
	}
}
