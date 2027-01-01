package integration_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

// TestCopyStallGateFailClosed runs two cells in a child test process: the
// first attempts the arm and its guard's cleanup then ends at the real
// option readback (commitStall through nativePoolResult) with an unavailable
// control directory, an invalid JSON result or a missing result, or ends in
// its restore by runtime.Goexit or a panic, or reads the baseline back
// although its stop never ran; the second cell asks the gate.
// In every case the second cell must not be admitted. A readback of the
// baseline is the positive control: the gate opens again.
func TestCopyStallGateFailClosed(t *testing.T) {
	if name := os.Getenv(copyStallGateChildEnv); name != "" {
		copyStallGateChild(t, name)
		return
	}
	for _, name := range []string{"unavailable-control", "invalid-json", "missing-result", "goexit", "panic", "stop-not-run", "verified"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCopyStallGateFailClosed$", "-test.v", "-test.count=1")
			cmd.Env = append(os.Environ(), copyStallGateChildEnv+"="+name)
			out, err := cmd.CombinedOutput()
			text := string(out)
			admitted, refused := strings.Contains(text, "GATE-ADMITTED"), strings.Contains(text, "GATE-REFUSED")
			switch name {
			case "verified":
				if err != nil || !admitted || refused {
					t.Fatalf("a verified cleanup did not reopen the gate (%v):\n%s", err, text)
				}
			case "stop-not-run":
				// The readback is the baseline, but the stop never returned.
				if err == nil || admitted || !refused || !strings.Contains(text, "did not complete") {
					t.Fatalf("a stop that never ran was settled (%v):\n%s", err, text)
				}
			case "panic":
				// The panic ends the child before the second cell.
				if err == nil || admitted || !strings.Contains(text, "injected cleanup panic") {
					t.Fatalf("a panicking cleanup let the next cell through (%v):\n%s", err, text)
				}
			default:
				if err == nil || admitted || !refused || !strings.Contains(text, "has not been verified") {
					t.Fatalf("an aborted cleanup let the next cell through (%v):\n%s", err, text)
				}
			}
		})
	}
}

// TestPublishAfterCleanups checks that a receipt is published after the
// subtest's later cleanups wrote into it.
func TestPublishAfterCleanups(t *testing.T) {
	var published []copyPrecommitReceipt
	t.Run("cleanup writes", func(t *testing.T) {
		var receipt copyPrecommitReceipt
		publishAfterCleanups(t, func() { published = append(published, receipt) })
		t.Cleanup(func() {
			receipt.ChunkRestore = true
			receipt.Stalled.Settled = &copyCommitStall{OSD: 2, Delay: 2}
		})
		receipt.Cell = "COPY_FROM/destination-before-commit"
	})
	if len(published) != 1 || !published[0].ChunkRestore || published[0].Stalled.Settled == nil || published[0].Cell == "" {
		t.Fatalf("published %+v", published)
	}
}

func TestCopyFromPrecommitJudgements(t *testing.T) {
	const gid = 4641
	route := osdFixtureOracle{Up: []int32{1, 0, 2}, Acting: []int32{1, 0, 2}, Replicas: 3, Pool: 4, Name: "dst", ID: 1, PrimaryID: 1, Shard: -1, Epoch: 30, PGID: "4.3", RawPGID: "4.d6c2a1e3", Address: "v2:192.0.2.11:6800/1"}
	stalledEvents := []string{"queued_for_pg", "reached_pg", "started", "waiting for subops from 0,2", "sub_op_commit_rec", "sub_op_commit_rec"}
	ops := opsInFlightSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3", Client: "client.4641.33",
		Ops: []opsInFlightOp{{Reqid: "client.4641.33:5", TID: 5, PGID: "4.3", Epoch: 30, FlagPoint: "waiting for sub ops", Events: stalledEvents}}}
	objecter := objecterRequestsSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3"}
	if op, err := checkCommitStalled(ops, objecter, route, gid, 5); err != nil || op.TID != 5 {
		t.Fatal("stalled commit refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot, *objecterRequestsSnapshot){
		"source read pending": func(_ *opsInFlightSnapshot, o *objecterRequestsSnapshot) {
			o.Ops = []objecterRequestsOp{{TID: 9, PG: "3.5", OSD: 0, Attempts: 1}}
		},
		"committed locally": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events = append(slices.Clone(stalledEvents), "op_commit")
		},
		"commit sent": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].Events, o.Ops[0].FlagPoint = append(slices.Clone(stalledEvents), "commit_sent"), "commit sent; apply or cleanup"
		},
		"one replica": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].Events = stalledEvents[:5] },
		"not issued":  func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops[0].Events = stalledEvents[:3] },
		"another op": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) {
			o.Ops[0].TID, o.Ops[0].Reqid = 6, "client.4641.33:6"
		},
		"copy answered": func(o *opsInFlightSnapshot, _ *objecterRequestsSnapshot) { o.Ops = nil },
		"absence claimed": func(_ *opsInFlightSnapshot, o *objecterRequestsSnapshot) {
			o.AbsenceEstablished = true
		},
	} {
		o, b := ops, objecter
		o.Ops = slices.Clone(ops.Ops)
		edit(&o, &b)
		if _, err := checkCommitStalled(o, b, route, gid, 5); err == nil {
			t.Error("stalled commit accepted:", name)
		}
	}

	trigger := opsInFlightSnapshot{Complete: true, Before: route, After: route, OSD: 1, PGID: "4.3", Client: "client.4641.37",
		Ops: []opsInFlightOp{{Reqid: "client.4641.37:7", TID: 7, PGID: "4.3", Epoch: 30, FlagPoint: "waiting for sub ops", Events: stalledEvents}}}
	if _, err := checkTriggerStalled(trigger, route, gid); err != nil {
		t.Fatal("stalled trigger refused:", err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot){
		"committed":      func(o *opsInFlightSnapshot) { o.Ops[0].Events = append(slices.Clone(stalledEvents), "op_commit") },
		"replica behind": func(o *opsInFlightSnapshot) { o.Ops[0].Events = stalledEvents[:5] },
		"copy client":    func(o *opsInFlightSnapshot) { o.Client = "client.4641.33" },
		"answered":       func(o *opsInFlightSnapshot) { o.Ops = nil },
		"another PG":     func(o *opsInFlightSnapshot) { o.Ops[0].PGID = "4.4" },
		"other primary":  func(o *opsInFlightSnapshot) { o.OSD = 0 },
		"incomplete":     func(o *opsInFlightSnapshot) { o.Complete = false },
	} {
		o := trigger
		o.Ops = slices.Clone(trigger.Ops)
		edit(&o)
		if _, err := checkTriggerStalled(o, route, gid); err == nil {
			t.Error("stalled trigger accepted:", name)
		}
	}

	// A stalled primary may answer from a map behind the placement, never
	// from one older than the copy's or from another interval.
	code := 0
	at := route
	at.Epoch = 32
	observation := func(q copyIntervalQuery) copyIntervalObservation {
		before, after := at, at
		return copyIntervalObservation{Before: &before, After: &after, Code: &code, Query: &q}
	}
	held := copyIntervalQuery{State: "active+clean", Epoch: 31, Up: route.Up, Acting: route.Acting, PGID: "4.3", SameIntervalSince: 28}
	if err := copyStalledInterval(observation(held), route); err != nil {
		t.Fatal("stalled interval refused:", err)
	}
	if err := copyIntervalHeld(observation(held), route); err == nil {
		t.Fatal("the ordinary witness accepted a primary behind the placement")
	}
	for name, edit := range map[string]func(*copyIntervalQuery){
		"older map":    func(q *copyIntervalQuery) { q.Epoch = 29 },
		"new interval": func(q *copyIntervalQuery) { q.SameIntervalSince = 31 },
		"other acting": func(q *copyIntervalQuery) { q.Acting = []int32{0, 1, 2} },
		"other PG":     func(q *copyIntervalQuery) { q.PGID = "4.4" },
	} {
		q := held
		edit(&q)
		if err := copyStalledInterval(observation(q), route); err == nil {
			t.Error("stalled interval accepted:", name)
		}
	}

	// The stall's undo: every path that the test did not end with its own
	// SIGKILL stops the daemon, and every path restarts it and reads the
	// baseline back.
	baseline := copyCommitStall{OSD: 2, Action: "show", Crash: 0, Delay: 2}
	armedNow := copyCommitStall{OSD: 2, Action: "show", Crash: 1 << 30, Delay: 60}
	type undo struct {
		stops, restores int
		stopErr         error
		restoreErr      error
		shown           copyCommitStall
	}
	run := func(killed bool, u *undo) (copyCommitStall, error) {
		return settleCommitStall(killed, baseline,
			func() error { u.stops++; return u.stopErr },
			func() error { u.restores++; return u.restoreErr },
			func() copyCommitStall { return u.shown })
	}
	for name, c := range map[string]struct {
		killed bool
		u      undo
		stops  int
		ok     bool
	}{
		// The arm and its readback succeeded and the trigger failed; the arm
		// or its readback failed; the arm took long; the daemon is still
		// running or exited on its own: all are stopped and restarted.
		"trigger failed after the arm":  {killed: false, u: undo{shown: baseline}, stops: 1, ok: true},
		"arm readback failed":           {killed: false, u: undo{shown: baseline}, stops: 1, ok: true},
		"killed by the test":            {killed: true, u: undo{shown: baseline}, stops: 0, ok: true},
		"stop refused":                  {killed: false, u: undo{stopErr: errors.New("no such container"), shown: baseline}, stops: 1, ok: false},
		"restart failed":                {killed: false, u: undo{restoreErr: errors.New("start failed"), shown: baseline}, stops: 1, ok: false},
		"still armed after the restart": {killed: false, u: undo{shown: armedNow}, stops: 1, ok: false},
		"delay left behind":             {killed: false, u: undo{shown: copyCommitStall{OSD: 2, Delay: 60}}, stops: 1, ok: false},
		"options not read":              {killed: false, u: undo{shown: copyCommitStall{OSD: 2, Failures: []string{"refused"}}}, stops: 1, ok: false},
		"another OSD answered":          {killed: false, u: undo{shown: copyCommitStall{OSD: 1, Delay: 2}}, stops: 1, ok: false},
		"killed, restarted still armed": {killed: true, u: undo{shown: armedNow}, stops: 0, ok: false},
	} {
		u := c.u
		_, err := run(c.killed, &u)
		// A failed stop never skips the final restart or the readback.
		if (err == nil) != c.ok || u.stops != c.stops || u.restores != 1 {
			t.Errorf("%s: err %v, %d stops, %d restores", name, err, u.stops, u.restores)
		}
	}
	// A stop error stays an error even when the readback is the baseline.
	if _, err := run(false, &undo{stopErr: errors.New("timed out"), shown: baseline}); err == nil || !strings.Contains(err.Error(), "stop the armed osd.2") {
		t.Errorf("a failed stop was settled: %v", err)
	}

	// An unverified settle closes the gate for every later cell.
	gate := &copyStallGate{}
	if err := gate.admit(); err != nil {
		t.Fatal("an open gate refused a cell:", err)
	}
	gate.unverified = errors.New("osd.2's runtime options were not read after the stall")
	if err := gate.admit(); err == nil || !strings.Contains(err.Error(), "not run") {
		t.Fatal("a closed gate admitted a cell:", err)
	}

	answered := osd.Reply{Transaction: 5, RetryAttempt: 1, UserVersion: 12, Operations: []osd.OperationResult{{Result: 0}}}
	if err := judgeLoggedResubmission(answered, 5, 12); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*osd.Reply){
		"executed again": func(r *osd.Reply) { r.UserVersion = 14 },
		"new request":    func(r *osd.Reply) { r.Transaction, r.RetryAttempt = 9, 0 },
		"refused":        func(r *osd.Reply) { r.Code = -2 },
	} {
		r := answered
		edit(&r)
		if err := judgeLoggedResubmission(r, 5, 12); err == nil {
			t.Error("resubmission accepted:", name)
		}
	}
}
