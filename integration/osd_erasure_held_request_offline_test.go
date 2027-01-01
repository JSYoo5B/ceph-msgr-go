package integration_test

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCheckHeldRequest(t *testing.T) {
	s, route := heldSnapshot()
	if op, err := checkHeldRequest(s, route, 4171, 21, 1025); err != nil || op.TID != 5 {
		t.Fatal("held request refused:", op, err)
	}
	newer, _ := heldSnapshot()
	newer.Before.Epoch, newer.After.Epoch = 1024, 1024
	if _, err := checkHeldRequest(newer, route, 4171, 21, 1025); err != nil {
		t.Fatal("held request at a newer epoch of the same placement refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot){
		"incomplete":         func(s *opsInFlightSnapshot) { s.Complete = false },
		"a recorded failure": func(s *opsInFlightSnapshot) { s.Failures = []string{"placement or epoch changed"} },
		"refused":            func(s *opsInFlightSnapshot) { s.Code = -22 },
		"claims absence":     func(s *opsInFlightSnapshot) { s.AbsenceEstablished = true },
		"placement moved":    func(s *opsInFlightSnapshot) { s.After.Epoch = 26 },
		"acting moved":       func(s *opsInFlightSnapshot) { s.After.Acting = []int32{3, 2, 1, crushItemNone} },
		"an older epoch":     func(s *opsInFlightSnapshot) { s.Before.Epoch, s.After.Epoch = 24, 24 },
		"at the held epoch":  func(s *opsInFlightSnapshot) { s.Before.Epoch, s.After.Epoch = 1025, 1025 },
		"another primary":    func(s *opsInFlightSnapshot) { s.OSD = 2 },
		"another PG":         func(s *opsInFlightSnapshot) { s.PGID = "3.6" },
		"another address": func(s *opsInFlightSnapshot) {
			s.Before.Address, s.After.Address = "v2:192.0.2.7:6800/2", "v2:192.0.2.7:6800/2"
		},
		"another client":          func(s *opsInFlightSnapshot) { s.Client = "client.4171.20" },
		"no op":                   func(s *opsInFlightSnapshot) { s.Ops = nil },
		"two ops":                 func(s *opsInFlightSnapshot) { s.Ops = append(s.Ops, s.Ops[0]) },
		"identity of another tid": func(s *opsInFlightSnapshot) { s.Ops[0].Reqid = "client.4171.21:6" },
		"zero tid":                func(s *opsInFlightSnapshot) { s.Ops[0].Reqid, s.Ops[0].TID = "client.4171.21:0", 0 },
		"another shard":           func(s *opsInFlightSnapshot) { s.Ops[0].PGID = "3.7s2" },
		"no shard":                func(s *opsInFlightSnapshot) { s.Ops[0].PGID = "3.7" },
		"the placement's epoch":   func(s *opsInFlightSnapshot) { s.Ops[0].Epoch = 25 },
		"not delayed":             func(s *opsInFlightSnapshot) { s.Ops[0].FlagPoint = "started" },
		"decoded": func(s *opsInFlightSnapshot) {
			s.Ops[0].Description = "osd_op(client.4171.21:5 3.7s0 3:e7854b6b:::obj:head [append 0~13] snapc 0=[] ondisk+write+returnvec e1025)"
		},
		"delayed for another wait": func(s *opsInFlightSnapshot) { s.Ops[0].FlagPoint = "waiting for peered" },
		"never reached the PG":     func(s *opsInFlightSnapshot) { s.Ops[0].Events = []string{"initiated", "queued_for_pg", heldEvent} },
		"waiting for peered":       func(s *opsInFlightSnapshot) { s.Ops[0].Events[len(s.Ops[0].Events)-1] = "waiting for peered" },
		"executed after the hold":  func(s *opsInFlightSnapshot) { s.Ops[0].Events = append(s.Ops[0].Events, "started") },
		"executed before the hold": func(s *opsInFlightSnapshot) { s.Ops[0].Events = slices.Insert(s.Ops[0].Events, 7, "started") },
	} {
		changed, _ := heldSnapshot()
		edit(&changed)
		if _, err := checkHeldRequest(changed, route, 4171, 21, 1025); err == nil {
			t.Error("snapshot accepted:", name)
		}
	}
	for name, c := range map[string]struct {
		gid   uint64
		inc   int32
		epoch uint32
	}{
		"another entity":          {gid: 4172, inc: 21, epoch: 1025},
		"another incarnation":     {gid: 4171, inc: 20, epoch: 1025},
		"another held epoch":      {gid: 4171, inc: 21, epoch: 1026},
		"held at the route epoch": {gid: 4171, inc: 21, epoch: 25},
		"held before the route":   {gid: 4171, inc: 21, epoch: 24},
	} {
		if _, err := checkHeldRequest(s, route, c.gid, c.inc, c.epoch); err == nil {
			t.Error("request accepted:", name)
		}
	}
}

func TestNewDials(t *testing.T) {
	before := map[string]int{"192.0.2.1:3300": 1, "192.0.2.7:6800": 1}
	if got := newDials(before, maps.Clone(before), "192.0.2.7:6800"); len(got) != 0 {
		t.Fatal("unchanged dials reported:", got)
	}
	// A MON session may reconnect; that is not an OSD connection.
	if got := newDials(before, map[string]int{"192.0.2.1:3300": 2, "192.0.2.7:6800": 1}, "192.0.2.7:6800"); len(got) != 0 {
		t.Fatal("a MON redial reported:", got)
	}
	for name, now := range map[string]map[string]int{
		"the OSD again":    {"192.0.2.1:3300": 1, "192.0.2.7:6800": 2},
		"another endpoint": {"192.0.2.1:3300": 1, "192.0.2.7:6800": 1, "192.0.2.8:6800": 1},
	} {
		if got := newDials(before, now, "192.0.2.7:6800"); len(got) != 1 {
			t.Error("dial not reported:", name, got)
		}
	}
	if got := newDials(before, map[string]int{"192.0.2.1:3300": 1, "192.0.2.7:6800": 3}, "192.0.2.7:6800"); len(got) != 1 || got[0] != (dialChange{endpoint: "192.0.2.7:6800", before: 1, now: 3}) {
		t.Error("two attempts at the OSD not reported with their counts:", got)
	}

	// The resubmission's one connection to the returned primary, at its old
	// endpoint or at a new one.
	const mon, old, moved, other = "192.0.2.1:3300", "192.0.2.7:6800", "192.0.2.7:6802", "192.0.2.8:6800"
	for name, c := range map[string]struct {
		now map[string]int
		at  string
	}{
		"one attempt at the old endpoint": {now: map[string]int{mon: 1, old: 2}, at: old},
		"one attempt at a new endpoint":   {now: map[string]int{mon: 1, old: 1, moved: 1}, at: moved},
		"one attempt and a MON redial":    {now: map[string]int{mon: 3, old: 2}, at: old},
	} {
		if err := checkOneDial(before, c.now, old, c.at); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	for name, c := range map[string]struct {
		now map[string]int
		at  string
	}{
		"no attempt":                                  {now: maps.Clone(before), at: old},
		"two attempts at the old endpoint":            {now: map[string]int{mon: 1, old: 3}, at: old},
		"two attempts at a new endpoint":              {now: map[string]int{mon: 1, old: 1, moved: 2}, at: moved},
		"the attempt at another endpoint":             {now: map[string]int{mon: 1, old: 2}, at: moved},
		"the attempt at the new endpoint and the old": {now: map[string]int{mon: 1, old: 2, moved: 1}, at: moved},
		"one attempt and another OSD":                 {now: map[string]int{mon: 1, old: 2, other: 1}, at: old},
	} {
		if err := checkOneDial(before, c.now, old, c.at); err == nil {
			t.Error("dials accepted:", name)
		}
	}
}

// TestEndWithin covers the bounded wait for the held request's end: a
// result within the wait, a worker that ends only on the cancellation and one
// that stays blocked, which must not hold the caller past wait and grace.
func TestEndWithin(t *testing.T) {
	const wait, grace = 20 * time.Millisecond, 20 * time.Millisecond
	done := make(chan int, 1)
	done <- 7
	if got, ok, late := endWithin(done, wait, grace, func() { t.Error("cancelled a call that ended") }); !ok || got != 7 || late != "" {
		t.Fatal("result within the wait refused:", got, ok, late)
	}
	onCancel := make(chan int, 1)
	cancelled := false
	if _, ok, late := endWithin(onCancel, wait, grace, func() { cancelled = true; onCancel <- 9 }); ok || !cancelled || !strings.Contains(late, "9") {
		t.Fatal("a call that ended only on the cancellation:", ok, cancelled, late)
	}
	blocked := make(chan int, 1)
	start := time.Now()
	_, ok, late := endWithin(blocked, wait, grace, func() {})
	if ok || !strings.Contains(late, "did not end") {
		t.Fatal("a blocked call:", ok, late)
	}
	if elapsed := time.Since(start); elapsed > wait+grace+time.Second {
		t.Fatal("a blocked call held the caller for", elapsed)
	}
}
