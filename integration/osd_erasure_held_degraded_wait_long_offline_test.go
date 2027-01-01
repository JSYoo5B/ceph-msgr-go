package integration_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestCheckDegradedWait(t *testing.T) {
	s, route := degradedWaitSnapshot()
	if op, err := checkDegradedWait(s, route, 4171, 71); err != nil || op.TID != 5 {
		t.Fatal("held write refused:", op, err)
	}
	newer, _ := degradedWaitSnapshot()
	newer.Before.Epoch, newer.After.Epoch = 26, 26
	if _, err := checkDegradedWait(newer, route, 4171, 71); err != nil {
		t.Fatal("held write in a dump at a newer epoch of the same placement refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot){
		"incomplete":         func(s *opsInFlightSnapshot) { s.Complete = false },
		"a recorded failure": func(s *opsInFlightSnapshot) { s.Failures = []string{"placement or epoch changed"} },
		"refused":            func(s *opsInFlightSnapshot) { s.Code = -22 },
		"claims absence":     func(s *opsInFlightSnapshot) { s.AbsenceEstablished = true },
		"placement moved":    func(s *opsInFlightSnapshot) { s.After.Epoch = 26 },
		"acting moved":       func(s *opsInFlightSnapshot) { s.After.Acting = []int32{3, 2, 1, crushItemNone} },
		"an older epoch":     func(s *opsInFlightSnapshot) { s.Before.Epoch, s.After.Epoch = 24, 24 },
		"another primary":    func(s *opsInFlightSnapshot) { s.OSD = 2 },
		"another PG":         func(s *opsInFlightSnapshot) { s.PGID = "3.6" },
		"another address": func(s *opsInFlightSnapshot) {
			s.Before.Address, s.After.Address = "v2:192.0.2.7:6800/2", "v2:192.0.2.7:6800/2"
		},
		"another client":          func(s *opsInFlightSnapshot) { s.Client = "client.4171.70" },
		"no op":                   func(s *opsInFlightSnapshot) { s.Ops = nil },
		"two ops":                 func(s *opsInFlightSnapshot) { s.Ops = append(s.Ops, s.Ops[0]) },
		"identity of another tid": func(s *opsInFlightSnapshot) { s.Ops[0].Reqid = "client.4171.71:6" },
		"zero tid":                func(s *opsInFlightSnapshot) { s.Ops[0].Reqid, s.Ops[0].TID = "client.4171.71:0", 0 },
		"another shard":           func(s *opsInFlightSnapshot) { s.Ops[0].PGID = "3.7s2" },
		"no shard":                func(s *opsInFlightSnapshot) { s.Ops[0].PGID = "3.7" },
		"another epoch":           func(s *opsInFlightSnapshot) { s.Ops[0].Epoch = 26 },
		"undecoded": func(s *opsInFlightSnapshot) {
			s.Ops[0].Description = "osd_op(client.4171.71:5 3.7s0 3.d6c2a1e7 (undecoded) ondisk+write+known_if_redirected e25)"
		},
		"another object": func(s *opsInFlightSnapshot) {
			s.Ops[0].Description = strings.Replace(s.Ops[0].Description, ":::obj:head", ":::other:head", 1)
		},
		"a snapshot object": func(s *opsInFlightSnapshot) {
			s.Ops[0].Description = strings.Replace(s.Ops[0].Description, ":::obj:head", ":::obj:4", 1)
		},
		"not delayed":         func(s *opsInFlightSnapshot) { s.Ops[0].FlagPoint = "started" },
		"waiting for missing": func(s *opsInFlightSnapshot) { s.Ops[0].FlagPoint = "waiting for missing object" },
		"waiting for the map": func(s *opsInFlightSnapshot) { s.Ops[0].FlagPoint = heldEvent },
		"never reached the PG": func(s *opsInFlightSnapshot) {
			s.Ops[0].Events = []string{"initiated", "queued_for_pg", degradedWaitEvent}
		},
		"another delay event":     func(s *opsInFlightSnapshot) { s.Ops[0].Events[len(s.Ops[0].Events)-1] = "waiting for scrub" },
		"executed after the wait": func(s *opsInFlightSnapshot) { s.Ops[0].Events = append(s.Ops[0].Events, "started") },
		"executed before the wait": func(s *opsInFlightSnapshot) {
			s.Ops[0].Events = slices.Insert(s.Ops[0].Events, 6, "started")
		},
		"requeued and held again": func(s *opsInFlightSnapshot) {
			s.Ops[0].Events = append(s.Ops[0].Events, "reached_pg", degradedWaitEvent)
		},
	} {
		changed, _ := degradedWaitSnapshot()
		edit(&changed)
		if _, err := checkDegradedWait(changed, route, 4171, 71); err == nil {
			t.Error("snapshot accepted:", name)
		}
	}
	for name, c := range map[string]struct {
		gid uint64
		inc int32
	}{
		"another entity":      {gid: 4172, inc: 71},
		"another incarnation": {gid: 4171, inc: 72},
	} {
		if _, err := checkDegradedWait(s, route, c.gid, c.inc); err == nil {
			t.Error("request accepted:", name)
		}
	}
	moved := route
	moved.Epoch = 26
	if _, err := checkDegradedWait(s, moved, 4171, 71); err == nil {
		t.Error("a dump older than the route accepted")
	}
}

func TestVersionAfter(t *testing.T) {
	for _, c := range []struct {
		a, b osd.Version
		want bool
	}{
		{a: osd.Version{Epoch: 27, Version: 3}, b: osd.Version{Epoch: 27, Version: 2}, want: true},
		{a: osd.Version{Epoch: 28, Version: 1}, b: osd.Version{Epoch: 27, Version: 2}, want: true},
		{a: osd.Version{Epoch: 27, Version: 2}, b: osd.Version{Epoch: 27, Version: 2}, want: false},
		{a: osd.Version{Epoch: 26, Version: 9}, b: osd.Version{Epoch: 27, Version: 2}, want: false},
	} {
		if got := versionAfter(c.a, c.b); got != c.want {
			t.Errorf("versionAfter(%+v, %+v) = %v", c.a, c.b, got)
		}
	}
}

func TestCheckStayedUp(t *testing.T) {
	before := osdMapState{Epoch: 35, OSD: 3, Up: true, In: true, UpFrom: 31, UpThru: 33, DownAt: 28}
	after := before
	after.Epoch, after.UpThru = 41, 39
	if err := checkStayedUp(before, after, 40); err != nil {
		t.Fatal("an OSD that stayed up refused:", err)
	}
	for name, edit := range map[string]func(b, a *osdMapState){
		"marked down":              func(b, a *osdMapState) { a.Up, a.DownAt = false, 38 },
		"marked down and up again": func(b, a *osdMapState) { a.UpFrom, a.DownAt = 39, 38 },
		"up again only":            func(b, a *osdMapState) { a.UpFrom = 39 },
		"down mark only":           func(b, a *osdMapState) { a.DownAt = 38 },
		"down before the window":   func(b, a *osdMapState) { b.Up = false },
		"another OSD":              func(b, a *osdMapState) { a.OSD = 2 },
		"before the fault epoch":   func(b, a *osdMapState) { a.Epoch = 39 },
		"an older dump after":      func(b, a *osdMapState) { b.Epoch, a.Epoch = 42, 41 },
	} {
		b, a := before, after
		edit(&b, &a)
		if err := checkStayedUp(b, a, 40); err == nil {
			t.Error("accepted:", name)
		}
	}
}
