package integration_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

// reconnectPreparedCapSnaps is a test consumer decision: data writeback has
// completed. One FLUSHSNAP is journaled by the old MDS while its ACK is
// deliberately dropped; the other remains unsent. After Lost the caller
// explicitly resubmits the first, proves completed-flush deduplication, and
// first-sends the second, without repeating either data writeback.
func (d dataRestart) reconnectPreparedCapSnaps(t *testing.T, ctx context.Context, ino, replaySnapshot uint64) (*mds.Connection, *mds.Session, *cephfsCapAgent, mds.Target) {
	t.Helper()
	request := d.request(t, ctx)
	oldSession, oldAgent, facts := d.session, d.agent, d.facts
	before := oldAgent.snapshot()
	beforeIO := d.countIO()
	identity := d.client.Snapshot()
	if len(before.CapSnaps) != 2 || before.CapSnaps[0].Ino != ino || before.CapSnaps[1].Ino != ino {
		t.Fatal("mixed cap-snap recovery requires two prepared generations", before.CapSnaps)
	}
	first := before.CapSnaps[0]
	key := cephfsFlushSnapKey{ino, first.Context.Sequence}
	facts["debug"] = request("debug-on")
	facts["cap_log_mark"] = request("cap-log-mark")
	facts["journal_pause"] = request("log-pause")
	if err := oldAgent.sendPreparedCapSnap(key, oldSession.SendCaps); err != nil {
		t.Fatal("admit first FLUSHSNAP on old session", err)
	}
	facts["old_admitted"] = oldAgent.snapshot().CapSnaps
	handler := capHandlerLine(ino, first.Transaction, first.Context.Sequence, "flushsnap")
	handled := func(log *nativeMDSCephFSCompletionLog) bool {
		return log != nil && slices.ContainsFunc(log.Lines, handler.MatchString)
	}
	journal := fmt.Sprintf("flushsnap snap %x client.%d", replaySnapshot, identity.GlobalID)
	deadline := time.Now().Add(15 * time.Second)
	for {
		observed := request("cap-log", strconv.FormatUint(identity.GlobalID, 10), strconv.FormatUint(uint64(identity.AddressNonce), 10))
		facts["old_caps_log"] = observed.CapLog
		if handled(observed.CapLog) && len(observed.CapLog.find(journal, fmt.Sprintf("on [inode 0x%x", ino))) != 0 {
			break
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("old MDS did not prove the selected FLUSHSNAP's owned journal path", handler, journal, observed.CapLog)
		}
	}
	// Close the ACK path before releasing the journal. The barrier confirms
	// durability; the attributed native log proves this exact ACK was dropped.
	facts["ack_blackhole"] = request("blackhole-on")
	facts["journal_resume"] = request("log-resume")
	facts["journal_barrier"] = request("flush-journal")
	deadline = time.Now().Add(15 * time.Second)
	for {
		observed := request("cap-log", strconv.FormatUint(identity.GlobalID, 10), strconv.FormatUint(uint64(identity.AddressNonce), 10))
		facts["old_caps_log"] = observed.CapLog
		if len(observed.CapLog.find("client blackhole", "client_caps(flushsnap_ack", fmt.Sprintf("ino 0x%x ", ino),
			fmt.Sprintf("tid %d ", first.Transaction), fmt.Sprintf("follows %x ", first.Context.Sequence))) != 0 {
			break
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("old MDS did not prove the selected durable FLUSHSNAP ACK was dropped", observed.CapLog)
		}
	}
	armed := request("restart-arm").Restart
	facts["prepared"], facts["armed"], facts["object_requests_before_restart"] = before.CapSnaps, armed, beforeIO
	fire := time.Now()
	facts["fire_started"] = fire
	request("restart-fire")
	select {
	case <-oldSession.Done():
	case <-time.After(45 * time.Second):
		t.Fatal("cap-snap session did not end after MDS restart")
	}
	lost := oldSession.Status()
	facts["lost"] = lost
	facts["resume_error"] = describeRecoveryError(oldSession.Err())
	if lost.State != mds.SessionLost || !describeRecoveryError(oldSession.Err()).SessionReset {
		t.Fatal("cap-snap session did not end with the restarted MDS's RESET", lost)
	}
	select {
	case <-oldAgent.done:
	case <-time.After(10 * time.Second):
		t.Fatal("old cap-snap agent did not stop")
	}
	oldSnapshot := oldAgent.snapshot()
	facts["agent_before_reconnect"] = oldSnapshot
	if len(oldSnapshot.Errors) != 0 || oldSnapshot.Pending != 0 {
		t.Fatal("old cap-snap agent ended with errors or unapplied pushes", oldSnapshot.Errors, oldSnapshot.Pending)
	}
	oldAgent.mu.Lock()
	pending, pendingOK := oldAgent.flushSnaps[key]
	cap := oldAgent.caps[ino]
	oldAgent.mu.Unlock()
	facts["old_pending_ack"] = pending
	if !pendingOK || pending.TID != first.Transaction || pending.Dirty != first.Caps.Dirty || cap == nil || cap.Released ||
		oldSnapshot.CapSnaps[0].Sent.IsZero() || oldSnapshot.CapSnaps[0].SentGeneration != lost.Generation || !oldSnapshot.CapSnaps[0].Acked.IsZero() ||
		!oldSnapshot.CapSnaps[1].Sent.IsZero() || !oldSnapshot.CapSnaps[1].Acked.IsZero() ||
		slices.ContainsFunc(oldSnapshot.SnapAcks, func(a cephfsFlushSnapAck) bool { return a.Transaction == first.Transaction }) {
		t.Fatal("old session accepted an ACK or lost the exact pending identity", oldSnapshot, pending)
	}
	result := d.reconnect(t, ctx, armed, ino, identity, beforeIO, func(c cephmds.CapReconnect) {
		if len(before.CapSnaps) != 2 || c.SnapFollows != before.CapSnaps[0].Context.Sequence {
			t.Fatal("reconnect omitted the first pending cap-snap follows", c, before.CapSnaps)
		}
	})
	agent := result.agent
	facts["new_observed"] = request("observe", strconv.FormatUint(identity.GlobalID, 10))
	facts["new_debug"] = request("debug-on")
	facts["new_cap_log_mark"] = request("cap-log-mark")
	if err := agent.resubmitCapSnaps([]uint64{first.Transaction}); err != nil {
		t.Fatal("explicit same-TID FLUSHSNAP resubmission after reconnect", err)
	}
	facts["explicit_resubmitted_tids"] = []uint64{first.Transaction}
	deadline = time.Now().Add(15 * time.Second)
	for {
		observed := request("cap-log", strconv.FormatUint(identity.GlobalID, 10), strconv.FormatUint(uint64(identity.AddressNonce), 10))
		facts["new_caps_log"] = observed.CapLog
		if handled(observed.CapLog) &&
			len(observed.CapLog.find(fmt.Sprintf("handle_client_caps already flushed tid %d for client.%d", first.Transaction, identity.GlobalID))) != 0 {
			break
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("new MDS did not prove the original TID's completed-flush branch", observed.CapLog)
		}
	}
	facts["new_debug_restored"] = request("debug-off")
	if err := agent.sendPreparedCapSnaps(ino); err != nil {
		t.Fatal("explicit first send of the remaining FLUSHSNAP after reconnect", err)
	}
	facts["object_requests_after_reconnect_and_flush"] = d.countIO()
	if d.countIO() != beforeIO {
		t.Fatal("metadata-only cap-snap flush repeated object writeback")
	}
	return result.connection, result.session, agent, result.target
}
