package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// requireMonForcedKill skips unless the fixture selected the MON forced-kill
// cells. Broad OSD selections match these test names too, but their fixture
// refuses SIGKILL of a MON and keeps the ordinary ticket validity.
func requireMonForcedKill(t *testing.T) {
	t.Helper()
	if os.Getenv("CEPH_MSGR_NATIVE_MON_FORCED_KILL") != "1" {
		t.Skip("SIGKILL of a MON requires this test alone as the exact selector with fixture capability mon-forced-kill")
	}
}

// requireMonKillReceipt checks the fixture's SIGKILL receipt for one MON: the
// container stopped with exit 137 and was not killed by the OOM handler.
func requireMonKillReceipt(t *testing.T, controlDir, name string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(controlDir, "mon-crash-state.json"))
	var crash struct {
		Daemon    string `json:"daemon"`
		ExitCode  *int   `json:"exit_code"`
		OOMKilled *bool  `json:"oom_killed"`
	}
	if err != nil || json.Unmarshal(data, &crash) != nil || crash.Daemon != "mon."+name || crash.ExitCode == nil || *crash.ExitCode != 137 || crash.OOMKilled == nil || *crash.OOMKilled {
		t.Fatalf("MON %s has no SIGKILL receipt (not an orderly shutdown or OOM): %+v %v", name, crash, err)
	}
}

// The relay withholds the exact server reply, then the connected MON is
// killed with SIGKILL instead of stopped in order. This is the forced-death
// counterpart of TestCephMonMapVersionConnectedStopIntegration: the MON has
// answered, the caller is still waiting, and the peer dies without shutdown.
// The pending call must end as an OutcomeUnknownError with a zero result whose
// cause is the peer loss (EOF or ECONNRESET), while its context is live and
// the 60 s keepalive cannot supply the result; it is not retransmitted, and
// one fresh call uses another MON, the next handle and the same GID and
// returns an OSDMap epoch bracketed by native reads.
//
// Both kill cells run with 120 s tickets so that routine renewal and native
// reclaim do not cross the out-of-quorum window; they are not evidence for the
// ordinary ticket lifetime. The relay decodes CRC frames only, so secure-mode
// request observation is not covered.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-monmapversionkill key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 capabilities=mon-forced-kill
//scenario:row osd.aes256k.ip6.crc.container.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-monmapversionkill key=aes256k service=aes256k mode=crc family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 capabilities=mon-forced-kill
//scenario:covers CLIENT to MON/MGR
//fixture:shareable kills a peon MON, restarts it and waits for a settled full quorum (cleanup does the same)
func TestCephMonMapVersionConnectedKillIntegration(t *testing.T) {
	requireMonForcedKill(t)
	runMapVersionConnectedLoss(t, "kill")
}

// monElectionStatus is the part of a MON's own mon_status that tells whether
// it can answer MMonGetVersion: only a leader or peon does.
type monElectionStatus struct {
	Name          string `json:"name"`
	State         string `json:"state"`
	ElectionEpoch uint64 `json:"election_epoch"`
	Quorum        []int  `json:"quorum"`
}

// monSessionTrimGrace bounds the interval, from the start of the last status
// request that the MON answered as a quorum member, in which a loss of the
// connection is attributed to the kill. The MON starts dropping client
// sessions two lease intervals (2 x mon_lease = 10 s) after it left the
// quorum, which is not earlier than that request; the difference is margin.
const monSessionTrimGrace = 7 * time.Second

func (s monElectionStatus) outOfQuorum() bool {
	return s.State != "" && s.State != "leader" && s.State != "peon" && len(s.Quorum) == 0
}

func (s monElectionStatus) inQuorum() bool {
	return (s.State == "leader" || s.State == "peon") && len(s.Quorum) != 0
}

// monTrimWindow keeps the conservative origin of the interval in which the
// out-of-quorum MON cannot yet have dropped its client sessions: the start
// of the latest status request that it answered as leader or peon. The MON
// was in quorum at some instant after that start, so it left no earlier.
// Nothing else moves the origin; in particular not the stops of its peers
// and not a status that already shows it out of quorum.
type monTrimWindow struct {
	origin time.Time
}

// observe records one answered status and the time its request started.
func (w *monTrimWindow) observe(asked time.Time, status monElectionStatus) {
	if status.inQuorum() && asked.After(w.origin) {
		w.origin = asked
	}
}

// admits reports whether an event at this time is inside the window. It is
// applied to the kill request and to the observed loss of the connection:
// a request inside the window does not bound a control that then stalls.
func (w monTrimWindow) admits(what string, at time.Time) error {
	if w.origin.IsZero() {
		return errors.New(what + ": the MON was never observed in quorum, so its session trim is not bounded")
	}
	if out := at.Sub(w.origin); out < 0 || out > monSessionTrimGrace {
		return fmt.Errorf("%s %s after the MON was last seen in quorum (limit %s): its own session trim could precede the kill", what, out, monSessionTrimGrace)
	}
	return nil
}

// awaitMonQuorumLossDuringStop polls the subject MON while the stop of its
// last peer runs elsewhere, and returns once that stop succeeded and a status
// showed the subject out of quorum. The two are tracked independently: a
// failed stop is returned at once, also while the subject still answers in
// quorum, and an out-of-quorum status ends the polling without ending the
// wait for the stop.
func awaitMonQuorumLossDuringStop(ctx context.Context, stopped <-chan error, interval time.Duration, poll func() monElectionStatus) (monElectionStatus, error) {
	var last monElectionStatus
	out, acknowledged := false, false
	for {
		// A stop result that is already there is taken before another poll.
		select {
		case err := <-stopped:
			if err != nil {
				return last, fmt.Errorf("stop control failed: %w", err)
			}
			acknowledged, stopped = true, nil
		default:
		}
		if !out {
			last = poll()
			out = last.outOfQuorum()
		}
		if out && acknowledged {
			return last, nil
		}
		var tick <-chan time.Time
		if !out {
			tick = time.After(interval)
		}
		select {
		case err := <-stopped:
			if err != nil {
				return last, fmt.Errorf("stop control failed: %w", err)
			}
			acknowledged, stopped = true, nil
		case <-tick:
		case <-ctx.Done():
			return last, fmt.Errorf("stop acknowledged=%t, subject out of quorum=%t: %w", acknowledged, out, ctx.Err())
		}
	}
}

// A request that the MON has read but not answered. The connected MON is
// first taken out of quorum by stopping the other two; pinned Monitor.cc
// handle_get_version then parks MMonGetVersion on waitfor_quorum without a
// reply. The barrier is on the wire: the relay sees the complete request,
// then a daemon-local command sent after it on the same connection is
// answered by the same MON, which is still out of quorum, and no version
// reply exists. Only then is that MON killed with SIGKILL. No reply is
// withheld by the test and no elapsed-time guess sets the fault phase.
// A MON out of quorum for two lease intervals drops every client session on
// its tick (Monitor.cc tick), so the kill and the observed connection end must
// both fall within 7 s of the last in-quorum status the MON answered. MONs
// restart in descending name order because the provider's readiness check of
// the bootstrap MON needs a quorum. That the operation sat on waitfor_quorum
// follows from ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc and the reported
// state, not from a daemon-side observation; a request delayed inside a MON
// that is in quorum is not covered.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-monmapversionunprocessedkill key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 capabilities=mon-forced-kill
//scenario:row osd.aes256k.ip6.crc.container.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-monmapversionunprocessedkill key=aes256k service=aes256k mode=crc family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 capabilities=mon-forced-kill
//scenario:covers CLIENT to MON/MGR
//fixture:shareable stops two MONs and kills the third; restarts all and waits for a settled full quorum
func TestCephMonMapVersionUnprocessedKillIntegration(t *testing.T) {
	requireMonForcedKill(t)
	options := integrationOptions(t)
	if options.ConnectionMode != messenger.CRCMode {
		t.Skip("the request-specific map-version relay requires the CRC fixture")
	}
	admin, _, _, _ := osdFixture(t)
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	_, subject, seed := quorumPeonSeed(t, ctx, admin)
	monState := admin.Snapshot().Monitor
	var others []string
	for _, member := range monState.Members {
		if member.Name != subject {
			others = append(others, member.Name)
		}
	}
	slices.Sort(others)
	if len(others) != 2 {
		t.Fatal("the cell needs exactly two other MONs to remove the quorum", monState.Members)
	}
	relay := newMapVersionRelay()
	dial := options.DialContext
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		return relay.wrap(conn, endpoint), nil
	}
	options.Monitors = []string{seed}
	options.MaxFrameSize = mapVersionRelayLimit
	// The loss must come from the killed peer, not the keepalive timeout.
	options.KeepaliveInterval, options.KeepaliveTimeout = 30*time.Second, 60*time.Second
	client, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(client)
	before := client.Snapshot()

	// down names every MON this test may have ended and has not yet tried
	// to restart. Ownership is recorded before each stop or kill: a
	// controller error cannot prove the daemon still runs, so restoration
	// stays mandatory. A name leaves the list before its start is requested,
	// so no start is repeated; the settled quorum is still required.
	var down []string
	settled := true
	defer func() {
		if settled {
			return
		}
		restore, stop := context.WithTimeout(context.Background(), 240*time.Second)
		defer stop()
		// The provider's readiness check of the bootstrap MON "a" needs a
		// quorum, so it restarts after the others.
		slices.Sort(down)
		for _, name := range slices.Backward(down) {
			if err := testcluster.ControlDaemon(restore, controlDir, "start", "mon", name); err != nil {
				markFixtureUnusable(t, controlDir, "map-version kill cell could not restart MON "+name)
				t.Error("restore MON", name, err)
				return
			}
		}
		if _, err := settleNativeMonitorElection(restore, admin, controlDir, "restarted", monState, monState.Members); err != nil {
			markFixtureUnusable(t, controlDir, "map-version kill cell full quorum did not settle")
			t.Error(err)
		}
	}()
	// A MON that has been out of quorum for two lease intervals (10 s) drops
	// its client sessions on every tick (pinned Monitor.cc tick, "out of
	// quorum too long"). The kill and the observed loss of the connection
	// must therefore fall inside an interval measured from the start of the
	// last status the MON answered as a quorum member, so such a drop cannot
	// be mistaken for the kill.
	var window monTrimWindow
	status := func(label string) monElectionStatus {
		t.Helper()
		asked := time.Now()
		result, err := client.MonTell(ctx, ceph.Command{JSON: []byte(`{"prefix":"mon_status","format":"json"}`)})
		var decoded monElectionStatus
		if err != nil || json.Unmarshal(result.Data, &decoded) != nil || decoded.Name != subject {
			t.Fatal("connected MON status", label, decoded, err)
		}
		window.observe(asked, decoded)
		return decoded
	}
	if initial := status("before the quorum loss"); initial.State != "peon" {
		t.Fatal("subject MON is not a peon of the full quorum", initial)
	}
	settled = false
	// With one peer stopped the subject and the other peer still form a
	// quorum.
	down = append(down, others[0])
	if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mon", others[0]); err != nil {
		t.Fatal("stop MON", others[0], err)
	}
	// That stop starts an election. The remaining pair must have formed its
	// quorum again before the last peer goes, or a status taken during that
	// election would be read as the final quorum loss.
	for {
		if pair := status("after the first peer stopped"); pair.inQuorum() {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the remaining two MONs did not form a quorum", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	// The last peer is stopped while the subject is polled, so the latest
	// in-quorum status is taken as close to the quorum loss as the polling
	// allows and does not depend on how long the stop takes.
	down = append(down, others[1])
	stopped, joined := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(joined)
		stopped <- testcluster.ControlDaemon(ctx, controlDir, "stop", "mon", others[1])
	}()
	// Registered after the restoration above, so it runs first on every
	// exit, including a fatal status read: no MON is restarted while the
	// stop request is still being published or acknowledged. The control
	// call is bounded by ctx.
	defer func() { <-joined }()
	// The control loop is serial: the stop is acknowledged before the kill
	// can be requested.
	electing, err := awaitMonQuorumLossDuringStop(ctx, stopped, 250*time.Millisecond, func() monElectionStatus {
		return status("waiting to leave the quorum")
	})
	if err != nil {
		t.Fatal("stop MON ", others[1], ": ", err, " (last status ", electing, ")")
	}

	relay.arm()
	type outcome struct {
		version control.MapVersionResult
		err     error
	}
	result := make(chan outcome, 1)
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		version, err := client.MapVersion(ctx, control.OSDMapKind)
		result <- outcome{version, err}
	}()
	defer func() {
		_ = client.Close()
		select {
		case <-callDone:
		case <-time.After(5 * time.Second):
			t.Error("original map-version worker did not join after client Close")
		}
	}()
	var sent mapVersionRequest
	select {
	case sent = <-relay.sent:
	case got := <-result:
		t.Fatal("map-version completed before its request was observed", got)
	case <-ctx.Done():
		t.Fatal("map-version request was not transmitted", ctx.Err())
	}
	if !strings.Contains(before.Monitor.Endpoint, sent.Endpoint) || sent.TID == 0 || sent.Handle == 0 || sent.Kind != "osdmap" {
		t.Fatal("observed request is not the admitted MON's query", before.Monitor.Endpoint, sent)
	}
	// This tell follows the request on the same connection. Its answer shows
	// that the MON read past the request, and reports the MON's state then.
	parked := status("after the request")
	i := slices.IndexFunc(relay.tellExchanges(), func(tell mapVersionTell) bool {
		return tell.Connection == sent.Connection && tell.Sequence > sent.Sequence && tell.Answered
	})
	requests, replies := relay.snapshot()
	if !parked.outOfQuorum() || i < 0 || len(requests) != 1 || len(replies) != 0 || client.Snapshot().Monitor.Endpoint != before.Monitor.Endpoint {
		t.Fatalf("no unanswered-request barrier: status=%+v later-tell=%t requests=%v replies=%v", parked, i >= 0, requests, replies)
	}
	select {
	case got := <-result:
		t.Fatal("map-version ended before the connected MON was killed", got)
	case held := <-relay.held:
		t.Fatal("the out-of-quorum MON answered the request", held)
	default:
	}
	t.Logf("unanswered request barrier: mon.%s state=%s election_epoch=%d quorum=%v; peer=%s connection=%d TID=%d sequence=%d handle=%d; later tell answered on that connection; version replies=0; dialed=%v",
		subject, parked.State, parked.ElectionEpoch, parked.Quorum, sent.Endpoint, sent.Connection, sent.TID, sent.Sequence, sent.Handle, relay.endpoints())

	down = append(down, subject)
	killRequested := time.Now()
	if err := window.admits("kill requested", killRequested); err != nil {
		t.Fatal(err)
	}
	if err := testcluster.ControlDaemon(ctx, controlDir, "kill", "mon", subject); err != nil {
		t.Fatal("kill the request's connected MON", err)
	}
	requireMonKillReceipt(t, controlDir, subject)
	var lost outcome
	select {
	case lost = <-result:
	case <-ctx.Done():
		t.Fatal("pending request did not end after the MON was killed", ctx.Err())
	}
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(lost.err, &unknown) || !mapVersionPeerLoss("kill", lost.err) || ctx.Err() != nil || lost.version != (control.MapVersionResult{}) {
		t.Fatal("killed MON did not end the request as an uncertain peer loss with an empty result", lost)
	}
	var ended mapVersionRelayEnd
	for ended.Connection != sent.Connection {
		select {
		case ended = <-relay.ended:
		case <-ctx.Done():
			t.Fatal("missing actual peer loss receipt", ctx.Err())
		}
	}
	requests, replies = relay.snapshot()
	if !mapVersionPeerLoss("kill", ended.Err) || ended.At.Before(killRequested) || len(requests) != 1 || len(replies) != 0 {
		t.Fatal("request was answered or retransmitted, or its connection ended before the kill", ended.Err, ended.At.Sub(killRequested), requests, replies)
	}
	// The kill request being in time does not bound the controller: the
	// connection itself must have ended before the MON could trim it.
	if err := window.admits("connection lost", ended.At); err != nil {
		t.Fatal(err)
	}
	t.Logf("connected MON %s killed with the request unanswered: GID=%d connection=%d TID=%d handle=%d terminal=%v transport=%v %s after the kill request, %s after the last in-quorum status request",
		subject, before.GlobalID, sent.Connection, sent.TID, sent.Handle, lost.err, ended.Err, ended.At.Sub(killRequested).Round(time.Millisecond), ended.At.Sub(window.origin).Round(time.Millisecond))

	// No MON runs now. Bring back the two stopped MONs; they form a quorum
	// without the killed one, and the client reaches them through the MonMap
	// it learned before the fault. They restart in descending name order: the
	// provider's readiness check of the bootstrap MON "a" needs a quorum, so
	// it restarts once another MON runs.
	for _, name := range slices.Backward(others) {
		down = slices.DeleteFunc(down, func(owned string) bool { return owned == name })
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mon", name); err != nil {
			t.Fatal("restart stopped MON", name, err)
		}
	}
	fresh, err := client.MapVersion(ctx, control.OSDMapKind)
	if err != nil || fresh.Newest == 0 || fresh.Oldest == 0 || fresh.Oldest > fresh.Newest {
		t.Fatal("fresh explicit map-version request after the kill", fresh, err)
	}
	after := client.Snapshot()
	requests, replies = relay.snapshot()
	if len(requests) != 2 || len(replies) != 1 {
		t.Fatal("lost or duplicated request/reply identity", requests, replies)
	}
	next := replies[0]
	if next.Held || next.Request != requests[1] || next.Request.Connection == sent.Connection || next.Request.Handle != sent.Handle+1 || fresh.Newest != next.Newest || fresh.Oldest != next.Oldest ||
		after.Monitor.Endpoint == before.Monitor.Endpoint || after.GlobalID != before.GlobalID || after.FSID != before.FSID || !strings.Contains(after.Monitor.Endpoint, next.Request.Endpoint) {
		t.Fatalf("fresh query identity differs: GID=%d->%d FSID-kept=%t endpoint=%s->%s sent=%+v fresh=%+v result=%+v",
			before.GlobalID, after.GlobalID, before.FSID == after.FSID, before.Monitor.Endpoint, after.Monitor.Endpoint, sent, next, fresh)
	}
	t.Logf("explicit recovery: peer=%s GID=%d connection=%d TID=%d sequence=%d handle=%d epoch=%d oldest=%d; original query not replayed",
		next.Request.Endpoint, after.GlobalID, next.Request.Connection, next.Request.TID, next.Request.Sequence, next.Request.Handle, fresh.Newest, fresh.Oldest)

	down = nil
	if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mon", subject); err != nil {
		t.Fatal("restart killed MON", err)
	}
	summary, err := settleNativeMonitorElection(ctx, admin, controlDir, "restarted", monState, monState.Members)
	if err != nil {
		markFixtureUnusable(t, controlDir, "map-version kill cell full quorum did not settle after restart")
		t.Fatal(err)
	}
	settled = true
	t.Log(summary)
	// Daemons re-register after the outage and can still move the OSDMap, so
	// the native comparison brackets one native read between two Go reads.
	for attempt := 1; ; attempt++ {
		first, err := client.MapVersion(ctx, control.OSDMapKind)
		if err != nil {
			t.Fatal("map-version after the full quorum returned", err)
		}
		native := nativePool(t, ctx, "versions", map[string]any{}).Epochs["osdmap"]
		second, err := client.MapVersion(ctx, control.OSDMapKind)
		if err != nil {
			t.Fatal("map-version after the native read", err)
		}
		if first.Newest == native && second.Newest == native && native >= fresh.Newest {
			t.Logf("restored quorum: Go newest=%d oldest=%d native=%d (bracketed, attempt %d)", second.Newest, second.Oldest, native, attempt)
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Go and native OSDMap epochs never agreed after recovery", first, native, second, ctx.Err())
		case <-time.After(time.Second):
		}
	}
	if final := client.Snapshot(); final.GlobalID != before.GlobalID || final.FSID != before.FSID {
		t.Fatal("client identity changed across the recovery", before.GlobalID, final.GlobalID)
	}
}
