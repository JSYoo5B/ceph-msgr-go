package integration_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

// readFault is one receipt of the owned-pool oracle mode readfault
// (tools/osd_pool_mode_readfault_oracle.py): an OSD's effective
// bluestore_debug_inject_read_err, the reply of one pinned test hook, the
// client ops of one object in one OSD's op history, or one PG's state and
// recovery counters.
type readFault struct {
	Action    string        `json:"action"`
	OSD       int32         `json:"osd"`
	Effective string        `json:"effective"`
	Code      int           `json:"code"`
	Output    string        `json:"output"`
	Ops       []readFaultOp `json:"ops"`
	Subreads  []string      `json:"subreads"`
	State     string        `json:"state"`
	Recovered uint64        `json:"num_objects_recovered"`
	Repaired  uint64        `json:"num_objects_repaired"`
}

type readFaultOp struct {
	Reqid       string   `json:"reqid"`
	Description string   `json:"description"`
	Events      []string `json:"events"`
}

func readFaultRun(t *testing.T, ctx context.Context, input map[string]any) readFault {
	t.Helper()
	var out struct {
		ReadFault readFault `json:"read_fault"`
	}
	nativePoolResult(t, ctx, "readfault", input, &out)
	if out.ReadFault.Action != input["action"] {
		t.Fatal("native read-fault receipt is for another action", out.ReadFault.Action)
	}
	return out.ReadFault
}

// readFaultSettle is how often an OSD's effective option is read again
// while the MON's configuration change reaches it.
const readFaultSettle = 20

// enableReadErrors sets bluestore_debug_inject_read_err on one OSD and
// reads it back until the OSD reports it. The returned function removes it
// and reads it back the same way; it also runs as a cleanup, where a
// removal that is not read back fails the test, and does nothing a second
// time.
func enableReadErrors(t *testing.T, ctx context.Context, osdID int32) func() {
	t.Helper()
	done := false
	disable := func(ctx context.Context) {
		if done {
			return
		}
		for i := 0; ; i++ {
			r := readFaultRun(t, ctx, map[string]any{"action": "config", "osd": osdID, "value": nil})
			if r.Effective == "false" {
				done = true
				t.Logf("osd.%d bluestore_debug_inject_read_err removed and read back false", osdID)
				return
			}
			if i == readFaultSettle {
				t.Errorf("osd.%d still reports bluestore_debug_inject_read_err %q after its removal", osdID, r.Effective)
				return
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	t.Cleanup(func() {
		restore, stop := context.WithTimeout(context.Background(), 60*time.Second)
		defer stop()
		disable(restore)
	})
	for i := 0; ; i++ {
		if r := readFaultRun(t, ctx, map[string]any{"action": "config", "osd": osdID, "value": "true"}); r.Effective == "true" {
			return func() { disable(ctx) }
		}
		if i == readFaultSettle {
			t.Fatalf("osd.%d never reported bluestore_debug_inject_read_err true", osdID)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// injectDataError arms the pinned injectdataerr on osd for the object's
// copy, or for its shard on an EC pool: BlueStore reads of it return -EIO
// while the OSD has bluestore_debug_inject_read_err, until it is removed.
func injectDataError(t *testing.T, ctx context.Context, osdID int32, object string, shard int) {
	t.Helper()
	input := map[string]any{"action": "inject", "osd": osdID, "command": "injectdataerr", "slot": 1, "object": object}
	if shard >= 0 {
		input["shard"] = shard
	}
	if r := readFaultRun(t, ctx, input); r.Code != 0 || r.Output != "ok" {
		t.Fatalf("osd.%d refused the data error inject of %s shard %d: %d %q", osdID, object, shard, r.Code, r.Output)
	}
}

// ecSubreads is the number of EC sub-reads naming object's head in osd's
// op history.
func ecSubreads(t *testing.T, ctx context.Context, osdID int32, object string) int {
	t.Helper()
	return len(readFaultRun(t, ctx, map[string]any{"action": "historic", "osd": osdID, "object": object}).Subreads)
}

// historicPublish bounds how long a completed op may take to appear in an
// OSD's op history. The reply does not order it: in the pinned
// src/common/TrackedOp.cc, OpHistory::insert only queues the op, and
// OpHistoryServiceThread inserts it from its own thread.
const historicPublish = 30 * time.Second

// historicOp returns the one op of submission in osd's op history for
// object. An op not yet published is read again until historicPublish
// passes; more than one op with the request ID fails at once.
func historicOp(t *testing.T, ctx context.Context, osdID int32, object string, submission osd.Submission) readFaultOp {
	t.Helper()
	reqid := fmt.Sprintf("client.%d.%d:%d", submission.GlobalID, submission.ClientIncarnation, submission.Transaction)
	deadline := time.Now().Add(historicPublish)
	for reads := 1; ; reads++ {
		r := readFaultRun(t, ctx, map[string]any{"action": "historic", "osd": osdID, "object": object})
		op, err := historicMatch(r.Ops, reqid)
		if err == nil {
			if reads > 1 {
				t.Logf("osd.%d published %s on %s at read %d of its history", osdID, reqid, object, reads)
			}
			return op
		}
		if err != errHistoricAbsent || !pollAgainContext(ctx, deadline, 500*time.Millisecond) {
			if err == errHistoricAbsent && ctx.Err() != nil {
				t.Fatal("historic operation lookup", ctx.Err())
			}
			t.Fatalf("osd.%d history after %d reads: %v on %s; ops of the object: %s", osdID, reads, err, object, historicSummary(r.Ops))
		}
	}
}

// errHistoricAbsent is the one history observation read again: the op is
// not published yet.
var errHistoricAbsent = fmt.Errorf("no op holds the request ID")

// historicMatch is the one op of ops with reqid.
func historicMatch(ops []readFaultOp, reqid string) (readFaultOp, error) {
	var found []readFaultOp
	for _, op := range ops {
		if op.Reqid == reqid {
			found = append(found, op)
		}
	}
	switch len(found) {
	case 0:
		return readFaultOp{}, errHistoricAbsent
	case 1:
		return found[0], nil
	}
	return readFaultOp{}, fmt.Errorf("%d ops hold the request ID %s", len(found), reqid)
}

// historicSummary keeps each observed op's request ID, description and
// events for a failure message.
func historicSummary(ops []readFaultOp) string {
	parts := make([]string, 0, len(ops))
	for _, op := range ops {
		parts = append(parts, fmt.Sprintf("%s %q %q", op.Reqid, op.Description, op.Events))
	}
	return fmt.Sprintf("%d [%s]", len(ops), strings.Join(parts, "; "))
}

// missingObjectEvent is the delay of a request parked for an unreadable
// object (pinned PrimaryLogPG.cc wait_for_unreadable_object and
// rep_repair_primary_object).
const missingObjectEvent = "waiting for missing object"

// parkedThenRun judges one op's complete event list: exactly one delay for
// the missing object, the op requeued and started after it, and done last.
// started is whether the op had started executing before it was parked:
// rep_repair_primary_object parks an op whose read failed (after
// mark_started), do_op parks an op on an unreadable head before it
// (src/osd/PrimaryLogPG.cc do_op, execute_ctx).
func parkedThenRun(events []string, started bool) error {
	wait := slices.Index(events, missingObjectEvent)
	if wait < 0 || slices.Index(events[wait+1:], missingObjectEvent) >= 0 {
		return fmt.Errorf("events %q do not hold exactly one %q", events, missingObjectEvent)
	}
	if len(events) == 0 || events[len(events)-1] != "done" {
		return fmt.Errorf("events %q do not end with done", events)
	}
	before, after := slices.Contains(events[:wait], "started"), events[wait+1:]
	if before != started {
		return fmt.Errorf("events %q: started before the park is %v, want %v", events, before, started)
	}
	requeued := slices.Index(after, "reached_pg")
	if requeued < 0 || !slices.Contains(after[requeued:], "started") {
		return fmt.Errorf("events %q do not reach the PG again and start after the park", events)
	}
	return nil
}

// notParked requires an op's complete event list to show no delay at all.
func notParked(events []string) error {
	for _, e := range events {
		if strings.HasPrefix(e, "waiting") {
			return fmt.Errorf("events %q hold the delay %q", events, e)
		}
	}
	if len(events) == 0 || events[len(events)-1] != "done" || !slices.Contains(events, "started") {
		return fmt.Errorf("events %q are not one started op that ended", events)
	}
	return nil
}

// TestReadFaultVerdictsRefuseEachDifference covers the cluster-free
// verdicts of the read-fault tests with native-shaped samples.
func TestReadFaultVerdictsRefuseEachDifference(t *testing.T) {
	parked := []string{"initiated", "throttled", "header_read", "all_read", "dispatched", "queued_for_pg", "reached_pg", missingObjectEvent, "reached_pg", "started", "done"}
	repaired := []string{"initiated", "queued_for_pg", "reached_pg", "started", missingObjectEvent, "queued_for_pg", "reached_pg", "started", "done"}
	if err := parkedThenRun(parked, false); err != nil {
		t.Fatal(err)
	}
	if err := parkedThenRun(repaired, true); err != nil {
		t.Fatal(err)
	}
	for name, sample := range map[string]struct {
		events  []string
		started bool
	}{
		"never parked":       {events: []string{"queued_for_pg", "reached_pg", "started", "done"}, started: false},
		"parked twice":       {events: []string{"reached_pg", missingObjectEvent, "reached_pg", missingObjectEvent, "reached_pg", "started", "done"}, started: false},
		"not done":           {events: parked[:len(parked)-1], started: false},
		"never requeued":     {events: []string{"reached_pg", missingObjectEvent, "started", "done"}, started: false},
		"never started":      {events: []string{"reached_pg", missingObjectEvent, "reached_pg", "done"}, started: false},
		"started before":     {events: repaired, started: false},
		"not started before": {events: parked, started: true},
	} {
		if parkedThenRun(sample.events, sample.started) == nil {
			t.Error("accepted", name)
		}
	}
	a := readFaultOp{Reqid: "client.4785.0:4", Description: "osd_op(read)", Events: []string{"done"}}
	b := readFaultOp{Reqid: "client.4785.0:5", Description: "osd_op(read)", Events: []string{"done"}}
	if op, err := historicMatch([]readFaultOp{b, a}, a.Reqid); err != nil || op.Reqid != a.Reqid {
		t.Fatal("history match:", op, err)
	}
	if _, err := historicMatch([]readFaultOp{b}, a.Reqid); err != errHistoricAbsent {
		t.Error("an unpublished op is not the one retried observation:", err)
	}
	if _, err := historicMatch([]readFaultOp{a, b, a}, a.Reqid); err == nil || err == errHistoricAbsent {
		t.Error("accepted or retried two ops with one request ID:", err)
	}
	if got := historicSummary([]readFaultOp{a}); !strings.Contains(got, a.Reqid) || !strings.Contains(got, "osd_op(read)") {
		t.Error("the failure summary drops the observed op:", got)
	}
	if err := notParked([]string{"queued_for_pg", "reached_pg", "started", "done"}); err != nil {
		t.Fatal(err)
	}
	for name, events := range map[string][]string{"parked": parked, "degraded": {"reached_pg", "waiting for degraded object", "started", "done"}, "unfinished": {"reached_pg", "started"}, "empty": nil} {
		if notParked(events) == nil {
			t.Error("accepted", name)
		}
	}
}
