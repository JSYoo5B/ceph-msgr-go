package integration_test

import (
	"slices"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

func TestCopyFromMultiChunkSourceJudgements(t *testing.T) {
	route := osdFixtureOracle{Up: []int32{1, 0, 2}, Acting: []int32{1, 0, 2}, Replicas: 3, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: -1, Epoch: 30, PGID: "4.3", RawPGID: "4.d6c2a1e3", Address: "v2:192.0.2.11:6800/1"}
	at := route
	at.Epoch = 32
	// The three-chunk source: the second chunk stops on the 33rd entry, the
	// only one whose key is 18 bytes, so the third copy-get prints in=47b
	// and an 11-byte position (in=40b) is some other entry.
	entries, cursors := copyThreeChunkSource()
	stop := copyOmapStop(multiChunkLimit, entries)
	if stop != 32 || entries[stop].Key != "omap-key-32"+copyThreeChunkCursorKey || !slices.Equal(cursors, []int{0, 0, 18}) || copyCursorInput(cursors[2]) != 47 {
		t.Fatalf("three-chunk source misjudged: stop %d key %q cursors %v", stop, entries[stop].Key, cursors)
	}
	if copyOmapStop(multiChunkLimit, entries[stop+1:]) != -1 || len(entries)-stop-1 != 15 {
		t.Fatal("the third chunk does not hold the last 15 entries")
	}
	for i, entry := range entries {
		if i > 0 && entries[i-1].Key >= entry.Key {
			t.Fatal("three-chunk keys are not sorted at", i)
		}
		if i != stop && len(entry.Key) == cursors[2] {
			t.Fatal("another key has the stop entry's length:", entry.Key)
		}
	}
	first := []string{"copy-get max 32768 in=29b"}
	later := []string{"assert-version v5", "copy-get max 32768 in=29b"}
	third := []string{"assert-version v5", "copy-get max 32768 in=47b"}
	if !copyChunkShape(first, multiChunkLimit, 0, 0) || copyChunkShape(first, multiChunkLimit, 5, 0) || !copyChunkShape(later, multiChunkLimit, 5, 0) || copyChunkShape(later, multiChunkLimit, 0, 0) || copyChunkShape(later, multiChunkLimit, 4, 0) ||
		!copyChunkShape(third, multiChunkLimit, 5, 18) || copyChunkShape(third, multiChunkLimit, 5, 0) || copyChunkShape(later, multiChunkLimit, 5, 18) || copyChunkShape([]string{"assert-version v5", "copy-get max 32768 in=40b"}, multiChunkLimit, 5, 18) {
		t.Fatal("copy-get shapes misjudged")
	}
	sent := objecterRequestsSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.3",
		Ops: []objecterRequestsOp{{TID: 12, PG: "3.5", OSD: 0, Attempts: 1, OSDOps: later, CopyGetMax: []uint64{32768}}}}
	if op, err := checkChunkSent(sent, route, 0, false, multiChunkLimit, 5, 0, 12, []uint64{9}); err != nil || op.TID != 12 {
		t.Fatal("sent later chunk refused:", err)
	}
	if _, err := checkChunkSent(sent, route, 0, false, multiChunkLimit, 5, 0, 0, []uint64{9}); err != nil {
		t.Fatal("sent later chunk of any tid refused:", err)
	}
	sentThird := sent
	sentThird.Ops = []objecterRequestsOp{{TID: 13, PG: "3.5", OSD: 0, Attempts: 1, OSDOps: third, CopyGetMax: []uint64{32768}}}
	if _, err := checkChunkSent(sentThird, route, 0, false, multiChunkLimit, 5, 18, 13, []uint64{9, 12}); err != nil {
		t.Fatal("sent third chunk refused:", err)
	}
	// A fresh TID whose cursor did not move on, or moved back to the start of
	// the OMAP, is not the third chunk.
	if _, err := checkChunkSent(sent, route, 0, false, multiChunkLimit, 5, 18, 0, []uint64{9}); err == nil {
		t.Error("a fresh copy-get at the second chunk's cursor accepted as the third")
	}
	client := opsInFlightSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.3", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.3", Epoch: 30, FlagPoint: "started", Events: []string{"queued_for_pg", "reached_pg", "started"}}}}
	held := func(tid uint64, ops []string) objecterRequestsSnapshot {
		return objecterRequestsSnapshot{Complete: true, Before: at, After: at, OSD: 1, PGID: "4.3",
			Ops: []objecterRequestsOp{{TID: tid, PG: "3.5", OSD: 0, Paused: true, OSDOps: ops, CopyGetMax: []uint64{32768}}}}
	}
	if _, read, err := checkChunkHeld(client, held(14, third), route, 4641, 33, multiChunkLimit, 5, 18, []uint64{9, 12}); err != nil || read.TID != 14 {
		t.Fatal("held third chunk refused:", err)
	}
	for name, ops := range map[string][]string{
		"the second chunk's cursor": later,
		"another OMAP position":     {"assert-version v5", "copy-get max 32768 in=40b"},
		"a longer position":         {"assert-version v5", "copy-get max 32768 in=48b"},
	} {
		if _, _, err := checkChunkHeld(client, held(14, ops), route, 4641, 33, multiChunkLimit, 5, 18, []uint64{9, 12}); err == nil {
			t.Error("held third chunk with a fresh tid accepted:", name)
		}
	}
	for name, edit := range map[string]func(*objecterRequestsSnapshot) (bool, uint64, uint64, []uint64){
		"paused wanted":     func(*objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) { return true, 5, 12, nil },
		"first chunk shape": func(*objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) { return false, 0, 12, nil },
		"another version":   func(*objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) { return false, 6, 12, nil },
		"another tid":       func(*objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) { return false, 5, 13, nil },
		"already served":    func(*objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) { return false, 5, 0, []uint64{12} },
		"an OMAP position": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops[0].OSDOps = []string{"assert-version v5", "copy-get max 32768 in=40b"}
			return false, 5, 12, nil
		},
		"no cursor": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops[0].OSDOps = []string{"assert-version v5", "copy-get max 32768"}
			return false, 5, 12, nil
		},
		"never sent": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops[0].Attempts = 0
			return false, 5, 12, nil
		},
		"sent twice": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops[0].Attempts = 2
			return false, 5, 12, nil
		},
		"another OSD": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops[0].OSD = 2
			return false, 5, 12, nil
		},
		"default chunk": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops[0].OSDOps = []string{"assert-version v5", "copy-get max 8388608 in=29b"}
			return false, 5, 12, nil
		},
		"two ops": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Ops = append(r.Ops, r.Ops[0])
			return false, 5, 12, nil
		},
		"incomplete": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.Complete = false
			return false, 5, 12, nil
		},
		"absence claimed": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.AbsenceEstablished = true
			return false, 5, 12, nil
		},
		"brackets differ": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.After.ID = 0
			return false, 5, 12, nil
		},
		"asked another": func(r *objecterRequestsSnapshot) (bool, uint64, uint64, []uint64) {
			r.OSD = 0
			return false, 5, 12, nil
		},
	} {
		s := sent
		s.Ops = slices.Clone(sent.Ops)
		paused, version, tid, served := edit(&s)
		if _, err := checkChunkSent(s, route, 0, paused, multiChunkLimit, version, 0, tid, served); err == nil {
			t.Error("sent chunk accepted:", name)
		}
	}

	code := 0
	entry := pgHistoryLocation{Tier: "log", Index: 4, Version: "30'7", Op: "modify", Object: "4:c7a5d36b:::dst:head", ReturnCode: &code}
	for _, logged := range []string{"modify", "replace"} {
		for _, want := range []string{"modify", "replace"} {
			e := entry
			e.Op = logged
			if err := copyEntryOnly([]pgHistoryLocation{e}, want, e.Object, "30'7", nil, nil); (err == nil) != (logged == want) {
				t.Errorf("a logged %s where %s is wanted: %v", logged, want, err)
			}
		}
	}
	extra, failed := 0, -34
	for name, edit := range map[string]func() ([]pgHistoryLocation, [][]pgHistoryLocation){
		"absent": func() ([]pgHistoryLocation, [][]pgHistoryLocation) { return nil, nil },
		"twice":  func() ([]pgHistoryLocation, [][]pgHistoryLocation) { return []pgHistoryLocation{entry, entry}, nil },
		"source present": func() ([]pgHistoryLocation, [][]pgHistoryLocation) {
			return []pgHistoryLocation{entry}, [][]pgHistoryLocation{nil, {entry}}
		},
		"extra id": func() ([]pgHistoryLocation, [][]pgHistoryLocation) {
			e := entry
			e.Tier, e.ExtraIndex = "extra_reqids", &extra
			return []pgHistoryLocation{e}, nil
		},
		"dup tier": func() ([]pgHistoryLocation, [][]pgHistoryLocation) {
			e := entry
			e.Tier = "dups"
			return []pgHistoryLocation{e}, nil
		},
		"error entry": func() ([]pgHistoryLocation, [][]pgHistoryLocation) {
			e := entry
			e.Op, e.ReturnCode = "error", &failed
			return []pgHistoryLocation{e}, nil
		},
		"another version": func() ([]pgHistoryLocation, [][]pgHistoryLocation) {
			e := entry
			e.Version = "30'8"
			return []pgHistoryLocation{e}, nil
		},
		"another object": func() ([]pgHistoryLocation, [][]pgHistoryLocation) {
			e := entry
			e.Object = "4:c7a5d36b:::other:head"
			return []pgHistoryLocation{e}, nil
		},
	} {
		locs, sources := edit()
		if copyEntryOnly(locs, entry.Op, entry.Object, "30'7", sources...) == nil {
			t.Error("copy entry accepted:", name)
		}
	}

	reply := osd.Reply{Code: -34, Transaction: 7, Operations: []osd.OperationResult{{Result: -115}}}
	if err := judgeSourceChange(false, reply, 7, 3); err != nil {
		t.Fatal("head source change refused:", err)
	}
	done := osd.Reply{Code: 0, Transaction: 7, Flags: cephosd.FlagOnDisk, UserVersion: 3, Operations: []osd.OperationResult{{Result: 0}}}
	if err := judgeSourceChange(true, done, 7, 3); err != nil {
		t.Fatal("snapshot copy refused:", err)
	}
	for name, c := range map[string]struct {
		snapshot bool
		edit     func(*osd.Reply)
	}{
		"head copied":           {snapshot: false, edit: func(r *osd.Reply) { r.Code, r.Operations[0].Result = 0, 0 }},
		"head overflow":         {snapshot: false, edit: func(r *osd.Reply) { r.Code = -75 }},
		"head per-op":           {snapshot: false, edit: func(r *osd.Reply) { r.Operations[0].Result = -34 }},
		"head another tid":      {snapshot: false, edit: func(r *osd.Reply) { r.Transaction = 8 }},
		"head retried":          {snapshot: false, edit: func(r *osd.Reply) { r.RetryAttempt = 1 }},
		"snapshot failed":       {snapshot: true, edit: func(r *osd.Reply) { r.Code, r.Operations[0].Result = -34, -115 }},
		"snapshot head version": {snapshot: true, edit: func(r *osd.Reply) { r.UserVersion = 4 }},
		"snapshot uncommitted":  {snapshot: true, edit: func(r *osd.Reply) { r.Flags = 0 }},
		"snapshot per-op":       {snapshot: true, edit: func(r *osd.Reply) { r.Operations[0].Result = -115 }},
		"snapshot two ops":      {snapshot: true, edit: func(r *osd.Reply) { r.Operations = append(r.Operations, r.Operations[0]) }},
	} {
		r := reply
		if c.snapshot {
			r = done
		}
		r.Operations = slices.Clone(r.Operations)
		c.edit(&r)
		if judgeSourceChange(c.snapshot, r, 7, 3) == nil {
			t.Error("source-change answer accepted:", name)
		}
	}
}
