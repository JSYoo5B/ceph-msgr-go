package integration_test

import (
	"reflect"
	"slices"
	"testing"
)

func TestCheckPGAbsent(t *testing.T) {
	receipt, route := pgAbsentObservation()
	if err := checkPGAbsent(receipt, route, 1, 24); err != nil {
		t.Fatal("active PG without the member refused:", err)
	}
	// The primary may not have counted its degraded objects yet, the interval
	// may start at the placement's epoch, the primary may be at a newer map,
	// and the recorded interval may have started at the recorded epoch.
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"undersized only":                   func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+undersized" },
		"another token order":               func(r *pgIntervalReceipt) { r.Observation.Query.State = "undersized+degraded+active" },
		"interval at the placement's epoch": func(r *pgIntervalReceipt) { r.Observation.Query.SameIntervalSince = 27 },
		"primary ahead":                     func(r *pgIntervalReceipt) { r.Observation.Query.Epoch = 28 },
	} {
		changed, _ := pgAbsentObservation()
		edit(&changed)
		if err := checkPGAbsent(changed, route, 1, 24); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	if err := checkPGAbsent(receipt, route, 1, 25); err != nil {
		t.Error("recorded interval that started at the recorded epoch refused:", err)
	}
	sets := func(up, acting []int32) func(*pgIntervalReceipt) {
		return func(r *pgIntervalReceipt) {
			for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
				p.Up, p.Acting = slices.Clone(up), slices.Clone(acting)
			}
			r.Observation.Query.Up, r.Observation.Query.Acting = slices.Clone(up), slices.Clone(acting)
		}
	}
	full, holed := []int32{3, 2, 1, 0}, []int32{3, crushItemNone, 1, 0}
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"not settled":                    func(r *pgIntervalReceipt) { r.Settled = false },
		"a recorded failure":             func(r *pgIntervalReceipt) { r.Failures = []string{"the primary reports peering"} },
		"a show receipt":                 func(r *pgIntervalReceipt) { r.Action = "show" },
		"a command was sent":             func(r *pgIntervalReceipt) { r.CommandSent = true },
		"a command is recorded":          func(r *pgIntervalReceipt) { r.Command = map[string]string{"prefix": "pg repeer", "pgid": "3.7"} },
		"no placement":                   func(r *pgIntervalReceipt) { r.Observation.Before = nil },
		"no second placement":            func(r *pgIntervalReceipt) { r.Observation.After = nil },
		"placement moved":                func(r *pgIntervalReceipt) { r.Observation.After.Epoch = 28 },
		"the member is still acting":     sets(full, full),
		"only the acting set has a hole": sets(full, holed),
		"only the up set has a hole":     sets(holed, full),
		"another position is empty":      sets([]int32{3, 2, crushItemNone, 0}, []int32{3, 2, crushItemNone, 0}),
		"two positions are empty":        sets([]int32{3, crushItemNone, crushItemNone, 0}, []int32{3, crushItemNone, crushItemNone, 0}),
		"another OSD took the position":  sets([]int32{3, 4, 1, 0}, []int32{3, 4, 1, 0}),
		"a shorter set":                  sets([]int32{3, 1, 0}, []int32{3, 1, 0}),
		"primary's acting is complete":   func(r *pgIntervalReceipt) { r.Observation.Query.Acting = slices.Clone(full) },
		"primary's up is complete":       func(r *pgIntervalReceipt) { r.Observation.Query.Up = slices.Clone(full) },
		"the same epoch":                 func(r *pgIntervalReceipt) { r.Observation.Before.Epoch, r.Observation.After.Epoch = 25, 25 },
		"under a pg_temp":                func(r *pgIntervalReceipt) { r.Observation.Before.PGTemp, r.Observation.After.PGTemp = true, true },
		"another address": func(r *pgIntervalReceipt) {
			r.Observation.Before.Address, r.Observation.After.Address = "v2:192.0.2.7:6801/2", "v2:192.0.2.7:6801/2"
		},
		"another PG":                func(r *pgIntervalReceipt) { r.Observation.Before.PGID, r.Observation.After.PGID = "3.6", "3.6" },
		"another min_size":          func(r *pgIntervalReceipt) { r.Observation.Before.MinSize, r.Observation.After.MinSize = 2, 2 },
		"target is not the primary": func(r *pgIntervalReceipt) { r.Observation.Before.ID, r.Observation.After.ID = 1, 1 },
		"another primary": func(r *pgIntervalReceipt) {
			for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
				p.PrimaryID, p.ID, p.Shard = 1, 1, 2
			}
			r.Observation.Query.Info.PGID, r.Observation.Query.Info.Shard = "3.7s2", 2
		},
		"query refused":                  func(r *pgIntervalReceipt) { r.Observation.Code = -11 },
		"query failure recorded":         func(r *pgIntervalReceipt) { r.Observation.QueryFailure = "pg query returned -11" },
		"no query":                       func(r *pgIntervalReceipt) { r.Observation.Query = nil },
		"clean":                          func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+clean" },
		"peering":                        func(r *pgIntervalReceipt) { r.Observation.Query.State = "peering" },
		"peered below min_size":          func(r *pgIntervalReceipt) { r.Observation.Query.State = "undersized+degraded+peered" },
		"recovering":                     func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+recovering+undersized+degraded" },
		"remapped":                       func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+undersized+remapped" },
		"active alone":                   func(r *pgIntervalReceipt) { r.Observation.Query.State = "active" },
		"degraded without undersized":    func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+degraded" },
		"a repeated token":               func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+undersized+undersized" },
		"answered for another shard":     func(r *pgIntervalReceipt) { r.Observation.Query.Info.PGID = "3.7s2" },
		"answered with another shard ID": func(r *pgIntervalReceipt) { r.Observation.Query.Info.Shard = 2 },
		"the recorded interval": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 24, 25
		},
		"an interval after the placement": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 28, 28
		},
		"not started in its interval":  func(r *pgIntervalReceipt) { r.Observation.Query.LastEpochStarted = 25 },
		"primary behind the placement": func(r *pgIntervalReceipt) { r.Observation.Query.Epoch = 26 },
	} {
		changed, _ := pgAbsentObservation()
		edit(&changed)
		if err := checkPGAbsent(changed, route, 1, 24); err == nil {
			t.Error("observation accepted:", name)
		}
	}
	// The request: only another position than the primary's, of a complete
	// recorded acting set, with an interval start that is not after it.
	for name, c := range map[string]struct {
		shard int
		since uint32
		edit  func(*osdFixtureOracle)
	}{
		"the primary's position":          {shard: 0, since: 24, edit: nil},
		"a position beyond the set":       {shard: 4, since: 24, edit: nil},
		"a negative position":             {shard: -1, since: 24, edit: nil},
		"another position":                {shard: 2, since: 24, edit: nil},
		"no recorded interval":            {shard: 1, since: 0, edit: nil},
		"an interval after the placement": {shard: 1, since: 26, edit: nil},
		"a recorded hole":                 {shard: 2, since: 24, edit: func(p *osdFixtureOracle) { p.Up, p.Acting = slices.Clone(holed), slices.Clone(holed) }},
		"recorded on another PG":          {shard: 1, since: 24, edit: func(p *osdFixtureOracle) { p.PGID = "3.6" }},
		"recorded at a newer epoch":       {shard: 1, since: 24, edit: func(p *osdFixtureOracle) { p.Epoch = 27 }},
		"recorded under a pg_temp":        {shard: 1, since: 24, edit: func(p *osdFixtureOracle) { p.PGTemp = true }},
		"recorded on another primary":     {shard: 1, since: 24, edit: func(p *osdFixtureOracle) { p.PrimaryID, p.ID = 0, 0 }},
	} {
		origin := route
		if c.edit != nil {
			c.edit(&origin)
		}
		if err := checkPGAbsent(receipt, origin, c.shard, c.since); err == nil {
			t.Error("request accepted:", name)
		}
	}

	// The return: a clean observation on the recorded placement in an
	// interval that started after the one without the member.
	changed, _ := pgIntervalChange()
	returned := pgIntervalReceipt{Action: "show", Observation: changed.Observation, Observations: 1, Settled: true}
	for _, absent := range []uint32{24, 26} {
		if err := checkPGReturned(returned, route, absent); err != nil {
			t.Errorf("clean PG in the interval since 27 refused after an interval since %d: %v", absent, err)
		}
	}
	for name, absent := range map[string]uint32{"the same interval": 27, "a later interval": 28, "no interval": 0} {
		if err := checkPGReturned(returned, route, absent); err == nil {
			t.Error("return accepted:", name)
		}
	}
	for name, edit := range map[string]func(*pgIntervalReceipt){
		"not clean":                func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+recovering+degraded" },
		"an absent receipt":        func(r *pgIntervalReceipt) { r.Action = "absent" },
		"still without the member": sets(holed, holed),
		"interval after the placement": func(r *pgIntervalReceipt) {
			r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 29, 29
		},
		"under a pg_temp": func(r *pgIntervalReceipt) { r.Observation.Before.PGTemp, r.Observation.After.PGTemp = true, true },
	} {
		changed, _ := pgIntervalChange()
		r := pgIntervalReceipt{Action: "show", Observation: changed.Observation, Observations: 1, Settled: true}
		edit(&r)
		if err := checkPGReturned(r, route, 26); err == nil {
			t.Error("return accepted:", name)
		}
	}
}

// TestReobserveAbsent covers the later observations of the PG without the
// member: a sample from a primary behind the placement's epoch is retried,
// never accepted, and a confirmed change of interval or state fails at once.
func TestReobserveAbsent(t *testing.T) {
	accepted, route := pgAbsentObservation()
	held := func(epoch uint32) pgIntervalReceipt {
		r, _ := pgAbsentObservation()
		r.Observation.Before.Epoch, r.Observation.After.Epoch, r.Observation.Query.Epoch = epoch, epoch, epoch
		return r
	}
	// The hosted sample: the MON published epoch 28 with the PG's sets
	// unchanged, and the primary still answered from epoch 27. The oracle
	// refused it.
	lagging := func(interval uint32) pgIntervalReceipt {
		r := held(28)
		r.Observation.Query.Epoch, r.Observation.Query.SameIntervalSince = 27, interval
		r.Settled, r.Failures = false, []string{"the primary is at map epoch 27, behind the placement's epoch"}
		return r
	}
	edited := func(r pgIntervalReceipt, edit func(*pgIntervalReceipt)) pgIntervalReceipt {
		edit(&r)
		return r
	}
	moved := edited(held(28), func(r *pgIntervalReceipt) { r.Observation.After.Epoch = 29 })
	noQuery := edited(held(28), func(r *pgIntervalReceipt) {
		r.Observation.Query, r.Observation.QueryFailure = nil, "pg query returned -11"
	})
	noRecord := edited(held(28), func(r *pgIntervalReceipt) { r.Observation.After = nil })
	later := edited(held(29), func(r *pgIntervalReceipt) {
		r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 29, 29
	})
	peering := edited(held(28), func(r *pgIntervalReceipt) { r.Observation.Query.State = "peering" })
	marked := edited(held(28), func(r *pgIntervalReceipt) {
		for _, p := range []*osdFixtureOracle{r.Observation.Before, r.Observation.After} {
			p.Up, p.Acting = []int32{3, 4, 1, 0}, []int32{3, 4, 1, 0}
		}
	})
	always := anyHeld
	for name, c := range map[string]struct {
		samples []pgIntervalReceipt
		want    func(pgIntervalReceipt) bool
		attempt int
		ok      bool
	}{
		"held at once":                      {samples: []pgIntervalReceipt{held(27)}, want: always, attempt: 1, ok: true},
		"held at a newer epoch":             {samples: []pgIntervalReceipt{held(28)}, want: always, attempt: 1, ok: true},
		"lagging, then held":                {samples: []pgIntervalReceipt{lagging(26), lagging(26), held(28)}, want: always, attempt: 3, ok: true},
		"moved around the query, then held": {samples: []pgIntervalReceipt{moved, held(29)}, want: always, attempt: 2, ok: true},
		"no query reply, then held":         {samples: []pgIntervalReceipt{noQuery, held(28)}, want: always, attempt: 2, ok: true},
		"no placement record, then held":    {samples: []pgIntervalReceipt{noRecord, held(28)}, want: always, attempt: 2, ok: true},
		"held until the wanted state": {samples: []pgIntervalReceipt{held(27), lagging(26), held(28)}, want: func(r pgIntervalReceipt) bool {
			return r.Observation.Before.Epoch == 28
		}, attempt: 3, ok: true},
		"persistent lag":                     {samples: []pgIntervalReceipt{lagging(26), lagging(26), lagging(26), lagging(26)}, want: always, attempt: 4, ok: false},
		"never the wanted state":             {samples: []pgIntervalReceipt{held(27), held(27), held(27), held(27)}, want: func(pgIntervalReceipt) bool { return false }, attempt: 4, ok: false},
		"a later interval":                   {samples: []pgIntervalReceipt{later, held(29)}, want: always, attempt: 1, ok: false},
		"a later interval, lagging":          {samples: []pgIntervalReceipt{lagging(28), held(28)}, want: always, attempt: 1, ok: false},
		"lagging, then a later interval":     {samples: []pgIntervalReceipt{lagging(26), later}, want: always, attempt: 2, ok: false},
		"lagging, then peering":              {samples: []pgIntervalReceipt{lagging(26), peering, held(28)}, want: always, attempt: 2, ok: false},
		"another OSD took the position":      {samples: []pgIntervalReceipt{marked, held(28)}, want: always, attempt: 1, ok: false},
		"an earlier interval from the reply": {samples: []pgIntervalReceipt{edited(held(28), func(r *pgIntervalReceipt) { r.Observation.Query.SameIntervalSince = 24 })}, want: always, attempt: 1, ok: false},
	} {
		next := 0
		observe := func() (pgIntervalReceipt, error) {
			r := c.samples[min(next, len(c.samples)-1)]
			next++
			return r, checkPGAbsent(r, route, 1, 24)
		}
		seen, attempt, err := reobserveInterval(accepted, 4, 0, observe, c.want)
		if (err == nil) != c.ok || attempt != c.attempt || next != c.attempt {
			t.Errorf("%s: attempt %d after %d observations, error %v; want attempt %d, accepted %t", name, attempt, next, err, c.attempt, c.ok)
			continue
		}
		if c.ok {
			if err := checkPGAbsent(seen, route, 1, 24); err != nil || seen.Observation.Query.SameIntervalSince != 26 {
				t.Errorf("%s: returned an observation that is not held in the interval since 26: %v", name, err)
			}
		}
	}
}

func TestRangeRecords(t *testing.T) {
	got := rangeRecords([]int{1, 2}, "25'1", "25'2")
	if want := []shardPartialWrite{{Shard: 1, From: "25'1", To: "25'2"}, {Shard: 2, From: "25'1", To: "25'2"}}; !slices.Equal(got, want) {
		t.Fatal("records", got, want)
	}
	if got := rangeRecords(nil, "25'1", "25'2"); len(got) != 0 {
		t.Fatal("records of no shard", got)
	}
}

// On k=3,m=1 the overwrite leaves shards 1 and 2 out and the outage takes
// shard 2. After the degraded write and the recovery, shard 2 holds every
// write (shardLogRecovered), while shard 1, which stayed, holds the writes
// that named it and its head is at the degraded write, its last entry.
func TestRecoveredShardLogsOfAStayedShard(t *testing.T) {
	writes := []shardWrite{{label: "full write", version: "25'1", named: []int{0, 1, 2, 3}}, {label: "partial overwrite", version: "25'2", named: []int{0, 3}}, {label: "degraded write", version: "27'3", named: []int{0, 1, 2, 3}}}
	returned, err := shardLogRecovered(writes, 4)
	if err != nil || !reflect.DeepEqual(returned, shardLogState{Held: []bool{true, true, true}, Head: "27'3", Past: false}) {
		t.Fatal("returned shard", returned, err)
	}
	for shard, want := range map[int]shardLogState{
		0: {Held: []bool{true, true, true}, Head: "27'3", Past: false},
		1: {Held: []bool{true, false, true}, Head: "27'3", Past: false},
		3: {Held: []bool{true, true, true}, Head: "27'3", Past: false},
	} {
		if got, err := shardLogExpected(writes, shard, 4, false); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("shard %d: %v %v; want %v", shard, got, err, want)
		}
	}
}

func TestShardLogRecovered(t *testing.T) {
	const object = "3:e65c9b8f:::obj:head"
	_, _, writes := shardLogReceipt([3]bool{true, true, true}, "25'3", "25'3")
	want, err := shardLogRecovered(writes, 4)
	if err != nil || !reflect.DeepEqual(want, shardLogState{Held: []bool{true, true, true}, Head: "25'3", Past: false}) {
		t.Fatal(want, err)
	}
	// Only a shard that holds every entry, the one that does not name it
	// included, with its head at the last one, is the recovered shape.
	for name, c := range map[string]struct {
		held       [3]bool
		head, last string
		equal      bool
	}{
		"every entry":                           {held: [3]bool{true, true, true}, head: "25'3", last: "25'3", equal: true},
		"without the entry it was left out of":  {held: [3]bool{true, false, true}, head: "25'3", last: "25'3", equal: false},
		"only the first entry, head at the end": {held: [3]bool{true, false, false}, head: "25'3", last: "25'1", equal: false},
		"only the first entry":                  {held: [3]bool{true, false, false}, head: "25'1", last: "25'1", equal: false},
		"the first two, head at the end":        {held: [3]bool{true, true, false}, head: "25'3", last: "25'2", equal: false},
	} {
		shard, locations, _ := shardLogReceipt(c.held, c.head, c.last)
		got, err := shardLogObservation(shard, locations, object, writes, 4)
		if err != nil && c.equal || err == nil && reflect.DeepEqual(got, want) != c.equal {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
	// The statement holds only for a sequence whose first and last write
	// name every shard.
	partial := []int{0, 2, 3}
	for name, c := range map[string]struct {
		writes []shardWrite
		shards int
	}{
		"no write":                      {writes: nil, shards: 4},
		"one write":                     {writes: writes[:1], shards: 4},
		"the last write names some":     {writes: writes[:2], shards: 4},
		"the first write names some":    {writes: []shardWrite{{label: "a", version: "25'1", named: partial}, writes[2]}, shards: 4},
		"another pool size":             {writes: writes, shards: 5},
		"one shard":                     {writes: []shardWrite{{label: "a", version: "25'1", named: []int{0}}, {label: "b", version: "25'2", named: []int{0}}}, shards: 1},
		"the last write names no shard": {writes: []shardWrite{writes[0], {label: "b", version: "25'2", named: nil}}, shards: 4},
	} {
		if got, err := shardLogRecovered(c.writes, c.shards); err == nil {
			t.Errorf("%s accepted: %+v", name, got)
		}
	}
	if got, err := shardLogRecovered(writes[:1:1], 4); err == nil {
		t.Error("a single write accepted:", got)
	}
	two := []shardWrite{writes[0], writes[2]}
	if got, err := shardLogRecovered(two, 4); err != nil || !reflect.DeepEqual(got, shardLogState{Held: []bool{true, true}, Head: "25'3", Past: false}) {
		t.Error("two writes that name every shard:", got, err)
	}
}

// TestReobserveReturned covers the observation of the PG clean again after
// the fixture's readiness control: a sample from a primary behind the
// placement's epoch is retried, never accepted, and a later interval, another
// state or the primary under another address fails at once.
func TestReobserveReturned(t *testing.T) {
	_, route := pgIntervalChange()
	clean := func(epoch uint32) pgIntervalReceipt {
		changed, _ := pgIntervalChange()
		r := pgIntervalReceipt{Action: "show", Observation: changed.Observation, Observations: 1, Settled: true}
		r.Observation.Before.Epoch, r.Observation.After.Epoch, r.Observation.Query.Epoch = epoch, epoch, epoch
		return r
	}
	accepted := clean(28)
	edited := func(r pgIntervalReceipt, edit func(*pgIntervalReceipt)) pgIntervalReceipt {
		edit(&r)
		return r
	}
	// Another OSD's up_thru at epoch 29, and the primary still at epoch 28.
	lagging := func(interval uint32) pgIntervalReceipt {
		return edited(clean(29), func(r *pgIntervalReceipt) {
			r.Observation.Query.Epoch, r.Observation.Query.SameIntervalSince = 28, interval
			r.Settled, r.Failures = false, []string{"the primary is at map epoch 28, behind the placement's epoch"}
		})
	}
	// The primary restarted again: the map names it under another address.
	readdressed := func(r *pgIntervalReceipt) {
		r.Observation.Before.Address, r.Observation.After.Address = "v2:192.0.2.7:6800/9", "v2:192.0.2.7:6800/9"
		r.Settled, r.Failures = false, []string{"the placement differs from the recorded one"}
	}
	later := edited(clean(30), func(r *pgIntervalReceipt) {
		r.Observation.Query.SameIntervalSince, r.Observation.Query.LastEpochStarted = 30, 30
	})
	for name, c := range map[string]struct {
		samples []pgIntervalReceipt
		attempt int
		ok      bool
	}{
		"held at once":                        {samples: []pgIntervalReceipt{clean(28)}, attempt: 1, ok: true},
		"held at a newer epoch":               {samples: []pgIntervalReceipt{clean(29)}, attempt: 1, ok: true},
		"lagging, then held":                  {samples: []pgIntervalReceipt{lagging(27), lagging(27), clean(29)}, attempt: 3, ok: true},
		"another address, lagging, then held": {samples: []pgIntervalReceipt{edited(lagging(27), readdressed), clean(29)}, attempt: 2, ok: true},
		"persistent lag":                      {samples: []pgIntervalReceipt{lagging(27), lagging(27), lagging(27), lagging(27)}, attempt: 4, ok: false},
		"a later interval":                    {samples: []pgIntervalReceipt{later, clean(30)}, attempt: 1, ok: false},
		"a later interval, lagging":           {samples: []pgIntervalReceipt{lagging(29), clean(29)}, attempt: 1, ok: false},
		"lagging, then a later interval":      {samples: []pgIntervalReceipt{lagging(27), later}, attempt: 2, ok: false},
		"the primary under another address":   {samples: []pgIntervalReceipt{edited(clean(29), readdressed), clean(29)}, attempt: 1, ok: false},
		"recovering again":                    {samples: []pgIntervalReceipt{edited(clean(29), func(r *pgIntervalReceipt) { r.Observation.Query.State = "active+recovering" }), clean(29)}, attempt: 1, ok: false},
	} {
		next := 0
		observe := func() (pgIntervalReceipt, error) {
			r := c.samples[min(next, len(c.samples)-1)]
			next++
			return r, checkPGReturned(r, route, 26)
		}
		seen, attempt, err := reobserveInterval(accepted, 4, 0, observe, anyHeld)
		if (err == nil) != c.ok || attempt != c.attempt || next != c.attempt {
			t.Errorf("%s: attempt %d after %d observations, error %v; want attempt %d, accepted %t", name, attempt, next, err, c.attempt, c.ok)
			continue
		}
		if c.ok {
			if err := checkPGReturned(seen, route, 26); err != nil || seen.Observation.Query.SameIntervalSince != 27 {
				t.Errorf("%s: returned an observation that is not held in the interval since 27: %v", name, err)
			}
		}
	}
}
