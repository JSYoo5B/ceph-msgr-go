package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func TestPGPeeredOn(t *testing.T) {
	seen, route := pgStateObservation(30, "undersized+degraded+peered", 1, 3)
	if err := seen.peeredOn(route, []int{1, 3}, 24); err != nil {
		t.Fatal("peered PG without shards 1 and 3 refused:", err)
	}
	if err := seen.peeredOn(route, []int{3, 1}, 24); err != nil {
		t.Fatal("the same positions in another order refused:", err)
	}
	if other, _ := pgStateObservation(30, "peered+undersized", 1, 3); other.peeredOn(route, []int{1, 3}, 24) != nil {
		t.Fatal("peered PG without degraded objects refused")
	}
	both := func(edit func(*osdFixtureOracle)) func(*pgIntervalObservation) {
		return func(o *pgIntervalObservation) {
			edit(o.Before)
			edit(o.After)
		}
	}
	for name, edit := range map[string]func(*pgIntervalObservation){
		"active":          func(o *pgIntervalObservation) { o.Query.State = "active+undersized+degraded" },
		"peering":         func(o *pgIntervalObservation) { o.Query.State = "peering" },
		"down":            func(o *pgIntervalObservation) { o.Query.State = "down" },
		"incomplete":      func(o *pgIntervalObservation) { o.Query.State = "incomplete" },
		"remapped":        func(o *pgIntervalObservation) { o.Query.State = "undersized+peered+remapped" },
		"placement moved": func(o *pgIntervalObservation) { o.After.Epoch = 31 },
		"no placement":    func(o *pgIntervalObservation) { o.Before = nil },
		"no query":        func(o *pgIntervalObservation) { o.Query = nil },
		"query refused":   func(o *pgIntervalObservation) { o.Code = -11 },
		"one position empty": both(func(p *osdFixtureOracle) {
			p.Up, p.Acting = holedSet([]int32{3, 2, 1, 0}, 1), holedSet([]int32{3, 2, 1, 0}, 1)
		}),
		"other positions empty": both(func(p *osdFixtureOracle) {
			p.Up, p.Acting = holedSet([]int32{3, 2, 1, 0}, 1, 2), holedSet([]int32{3, 2, 1, 0}, 1, 2)
		}),
		"a pg_temp":                  both(func(p *osdFixtureOracle) { p.PGTemp = true }),
		"another primary":            both(func(p *osdFixtureOracle) { p.ID, p.PrimaryID, p.Shard = 1, 1, 2 }),
		"another address":            both(func(p *osdFixtureOracle) { p.Address = "v2:192.0.2.9:6800/9" }),
		"the recorded epoch":         both(func(p *osdFixtureOracle) { p.Epoch = 25 }),
		"query on other sets":        func(o *pgIntervalObservation) { o.Query.Acting = []int32{3, 2, 1, 0} },
		"answered for another shard": func(o *pgIntervalObservation) { o.Query.Info.PGID, o.Query.Info.Shard = "3.7s2", 2 },
		"the recorded interval":      func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 24 },
		"interval after placement":   func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 31 },
		"primary behind":             func(o *pgIntervalObservation) { o.Query.Epoch = 29 },
	} {
		changed, _ := pgStateObservation(30, "undersized+degraded+peered", 1, 3)
		edit(&changed)
		if err := changed.peeredOn(route, []int{1, 3}, 24); err == nil {
			t.Error("observation accepted:", name)
		}
	}
	for name, c := range map[string]struct {
		holes []int
		since uint32
	}{
		"no positions":           {holes: nil, since: 24},
		"one position":           {holes: []int{1}, since: 24},
		"the primary's position": {holes: []int{0, 1}, since: 24},
		"a repeated position":    {holes: []int{1, 1}, since: 24},
		"out of range":           {holes: []int{1, 4}, since: 24},
		"no recorded interval":   {holes: []int{1, 3}, since: 0},
		"interval after origin":  {holes: []int{1, 3}, since: 26},
	} {
		if err := seen.peeredOn(route, c.holes, c.since); err == nil {
			t.Error("request accepted:", name)
		}
	}
}

func TestPGActiveWithoutAndCleanAgain(t *testing.T) {
	seen, route := pgStateObservation(32, "active+undersized+degraded", 1)
	if err := seen.activeWithout(route, []int{1}, 30); err != nil {
		t.Fatal("active PG without shard 1 refused:", err)
	}
	for name, edit := range map[string]func(*pgIntervalObservation){
		"peered":           func(o *pgIntervalObservation) { o.Query.State = "undersized+degraded+peered" },
		"clean":            func(o *pgIntervalObservation) { o.Query.State = "active+clean" },
		"the old interval": func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 30 },
		"not started":      func(o *pgIntervalObservation) { o.Query.LastEpochStarted = 25 },
		"primary behind":   func(o *pgIntervalObservation) { o.Query.Epoch = 31 },
		"placement moved":  func(o *pgIntervalObservation) { o.After.Epoch = 33 },
	} {
		changed, _ := pgStateObservation(32, "active+undersized+degraded", 1)
		edit(&changed)
		if err := changed.activeWithout(route, []int{1}, 30); err == nil {
			t.Error("observation accepted:", name)
		}
	}
	if err := seen.activeWithout(route, []int{1, 3}, 30); err == nil {
		t.Error("two empty positions below min_size accepted")
	}

	clean, _ := pgStateObservation(34, "active+clean")
	clean.Before.Address, clean.After.Address = "v2:192.0.2.7:6800/9", "v2:192.0.2.7:6800/9"
	back, err := clean.cleanAgainOn(route, 31)
	if err != nil || back.Address != "v2:192.0.2.7:6800/9" || back.Epoch != 34 {
		t.Fatal("clean PG on the recorded placement refused:", back, err)
	}
	for name, edit := range map[string]func(*pgIntervalObservation){
		"the recorded interval": func(o *pgIntervalObservation) { o.Query.SameIntervalSince = 31 },
		"a hole":                func(o *pgIntervalObservation) { o.Before.Acting[1], o.After.Acting[1] = crushItemNone, crushItemNone },
		"another primary":       func(o *pgIntervalObservation) { o.Before.PrimaryID, o.After.PrimaryID = 2, 2 },
		"recovering":            func(o *pgIntervalObservation) { o.Query.State = "active+recovering" },
	} {
		changed, _ := pgStateObservation(34, "active+clean")
		edit(&changed)
		if _, err := changed.cleanAgainOn(route, 31); err == nil {
			t.Error("observation accepted:", name)
		}
	}
}

func TestPGBackoffBounds(t *testing.T) {
	for _, c := range []struct {
		seed   uint32
		pgNum  int
		end    uint32
		endMax bool
	}{
		// Eight PGs: the seeds in bit-reversed order are 0 4 2 6 1 5 3 7.
		{seed: 0, pgNum: 8, end: 4, endMax: false}, {seed: 4, pgNum: 8, end: 2, endMax: false}, {seed: 6, pgNum: 8, end: 1, endMax: false}, {seed: 3, pgNum: 8, end: 7, endMax: false}, {seed: 7, pgNum: 8, end: 0, endMax: true},
		{seed: 0, pgNum: 1, end: 0, endMax: true}, {seed: 1, pgNum: 2, end: 0, endMax: true}, {seed: 0, pgNum: 2, end: 1, endMax: false},
	} {
		begin, end, endMax, err := pgBackoffBounds(c.seed, c.pgNum)
		if err != nil || begin != c.seed || end != c.end || endMax != c.endMax {
			t.Errorf("seed %d of %d PGs: [%d, %d max %v) %v; want end %d max %v", c.seed, c.pgNum, begin, end, endMax, err, c.end, c.endMax)
		}
	}
	for _, c := range [][2]int{{8, 8}, {0, 6}, {0, 0}} {
		if _, _, _, err := pgBackoffBounds(uint32(c[0]), c[1]); err == nil {
			t.Error("bounds of seed", c[0], "of", c[1], "PGs accepted")
		}
	}
}

func TestCheckOSDDials(t *testing.T) {
	snapshot := map[string]int{"192.0.2.1:3300": 1, "192.0.2.7:6800": 1, "192.0.2.8:6800": 1}
	osds := []string{"192.0.2.7:6800", "192.0.2.8:6800"}
	with := func(changes map[string]int) map[string]int {
		now := maps.Clone(snapshot)
		maps.Copy(now, changes)
		return now
	}
	for name, now := range map[string]map[string]int{
		"a new endpoint":                  with(map[string]int{"192.0.2.9:6800": 1}),
		"an endpoint dialed before":       with(map[string]int{"192.0.2.7:6800": 2}),
		"a new endpoint and a MON redial": with(map[string]int{"192.0.2.9:6800": 1, "192.0.2.1:3300": 2}),
	} {
		at := "192.0.2.9:6800"
		if name == "an endpoint dialed before" {
			at = "192.0.2.7:6800"
		}
		if err := checkOSDDials(snapshot, now, osds, at); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	for name, now := range map[string]map[string]int{
		"no dial":                   snapshot,
		"two attempts":              with(map[string]int{"192.0.2.9:6800": 2}),
		"another OSD as well":       with(map[string]int{"192.0.2.9:6800": 1, "192.0.2.8:6800": 2}),
		"an unknown endpoint":       with(map[string]int{"192.0.2.9:6800": 1, "192.0.2.10:6800": 1}),
		"only the old OSD":          with(map[string]int{"192.0.2.8:6800": 2}),
		"elsewhere than the target": with(map[string]int{"192.0.2.10:6800": 1}),
	} {
		if err := checkOSDDials(snapshot, now, osds, "192.0.2.9:6800"); err == nil {
			t.Error("dials accepted:", name)
		}
	}
}

func TestRestoreOSDOutages(t *testing.T) {
	run := func(failStart map[int32]bool, cleanErr error) ([]string, []error) {
		var calls []string
		errs := restoreOSDOutages([]int32{3, 1, 2}, func(id int32) error {
			calls = append(calls, "start "+strconv.Itoa(int(id)))
			if failStart[id] {
				return errors.New("start refused")
			}
			return nil
		}, func() error {
			calls = append(calls, "clean")
			return cleanErr
		})
		return calls, errs
	}
	if calls, errs := run(nil, nil); len(errs) != 0 || !slices.Equal(calls, []string{"start 3", "start 1", "start 2", "clean"}) {
		t.Fatal("every start succeeded:", calls, errs)
	}
	// A failed start does not stop the later ones, and the clean state is
	// not asked for while an OSD is down.
	if calls, errs := run(map[int32]bool{3: true}, nil); len(errs) != 2 || !slices.Equal(calls, []string{"start 3", "start 1", "start 2"}) ||
		!strings.Contains(errs[0].Error(), "osd.3") || !strings.Contains(errs[1].Error(), "not checked") {
		t.Fatal("the first start failed:", calls, errs)
	}
	if calls, errs := run(map[int32]bool{1: true, 2: true}, nil); len(errs) != 3 || !slices.Equal(calls, []string{"start 3", "start 1", "start 2"}) {
		t.Fatal("two later starts failed:", calls, errs)
	}
	if calls, errs := run(nil, errors.New("not clean")); len(errs) != 1 || !slices.Equal(calls, []string{"start 3", "start 1", "start 2", "clean"}) {
		t.Fatal("the clean check failed:", calls, errs)
	}
}

// TestECEpochRunRecoversEveryOutageOnce ends a run early with OSDs killed
// and not started, as a fatal check after the kills would, against a fake
// fixture control that refuses the clean check while any OSD it killed is
// down. The run's cleanups must start every outstanding OSD, ask for clean
// PGs once after the last start and remove the pool only after that.
func TestECEpochRunRecoversEveryOutageOnce(t *testing.T) {
	t.Setenv("CEPH_MSGR_CONTROL_DIR", t.TempDir())
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	for name, c := range map[string]struct {
		body func(r *ecEpochRun)
		want []string
	}{
		"two OSDs down": {body: func(r *ecEpochRun) { r.kill(3); r.kill(1) },
			want: []string{"kill osd 3", "kill osd 1", "start osd 3", "start osd 1", "verify osd-ready clean", "remove pool"}},
		"one of two started": {body: func(r *ecEpochRun) { first := r.kill(3); r.kill(1); r.start(first) },
			want: []string{"kill osd 3", "kill osd 1", "start osd 3", "start osd 1", "verify osd-ready clean", "remove pool"}},
		"both started": {body: func(r *ecEpochRun) { a, b := r.kill(3), r.kill(1); r.start(b); r.start(a) },
			want: []string{"kill osd 3", "kill osd 1", "start osd 1", "start osd 3", "remove pool"}},
		"no outage": {body: func(*ecEpochRun) {}, want: []string{"remove pool"}},
	} {
		var calls []string
		down := map[string]bool{}
		var refused error
		t.Run(name, func(t *testing.T) {
			control := func(_ context.Context, action, daemon, id string) error {
				calls = append(calls, strings.Join([]string{action, daemon, id}, " "))
				switch {
				case action == "kill" && daemon == "osd":
					down[id] = true
					receipt, _ := json.Marshal(map[string]any{"daemon": "osd." + id, "exit_code": 137, "id": "fake-ctr", "oom_killed": false})
					return testcluster.WritePublicEvidence(filepath.Join(dir, "osd-crash-state.json"), receipt)
				case action == "start" && daemon == "osd":
					delete(down, id)
				case action == "verify" && daemon == "osd-ready" && len(down) != 0:
					refused = fmt.Errorf("clean PGs asked for with osd %v down", slices.Sorted(maps.Keys(down)))
					return refused
				}
				return nil
			}
			r := &ecEpochRun{t: t, ctx: context.Background(), control: control}
			r.teardown(func() { calls = append(calls, "remove pool") })
			// The test ends here, before any explicit restart or clean check.
			c.body(r)
		})
		if refused != nil || len(down) != 0 || !slices.Equal(calls, c.want) {
			t.Errorf("%s: fixture controls %q (down %v, %v); want %q", name, calls, down, refused, c.want)
		}
	}
}
