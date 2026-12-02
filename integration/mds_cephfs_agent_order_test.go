package integration_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
)

// TestCephFSCapAgentDefersPushAheadOfItsReply covers the ordering behind
// #273. A GETATTR reply issues Fs on a directory (cap sequence 6); the MDS
// then moves the directory's filelock back to mix and revokes Fs (sequence 7,
// issue_seq 6). The reply reaches the consumer through Wait and the revoke
// through the session events, so the agent may see the revoke first. Handled
// then, the revoke looks like no change and goes unacknowledged, and the
// reply applied afterwards restores Fs: the MDS keeps the lock in sync->mix
// and a request on the replica rank waits for it. The agent defers a push
// whose issue_seq is newer than the tracked reply, as the native client
// handles the reply first, and acknowledges once the reply is applied.
func TestCephFSCapAgentDefersPushAheadOfItsReply(t *testing.T) {
	const ino = 0x10000000001
	base := uint32(cephCapPin | cephCapAuthShared | cephCapLinkShared | cephCapXattrShared)
	stat := func(seq, caps uint32) *cephmsgr.MDSInodeStat {
		return &cephmsgr.MDSInodeStat{Ino: ino, Mode: 0o40755, NLink: 1, Cap: cephmsgr.MDSReplyCap{Caps: caps, CapID: 1, Seq: seq}}
	}
	revoke := func(seq, issue uint32) cephmsgr.MDSSessionEvent {
		return cephmsgr.MDSSessionEvent{Arrival: uint64(seq) + 60, Received: time.Now(), Caps: &cephmsgr.MDSCaps{Op: cephmsgr.MDSCapOpRevoke, Ino: ino, CapID: 1, Seq: seq,
			IssueSeq: issue, Caps: base, Mode: 0o40755, NLink: 1}}
	}
	for _, tc := range []struct {
		name string
		// replyFirst applies the issuing reply before the revoke arrives.
		replyFirst bool
	}{{"reply first", true}, {"revoke first", false}} {
		t.Run(tc.name, func(t *testing.T) {
			a := newCephFSCapAgent(context.Background(), nil)
			var sent []cephmsgr.MDSCaps
			a.capSend = func(_ context.Context, m cephmsgr.MDSCaps, _ uint64) error {
				sent = append(sent, m)
				return nil
			}
			a.mu.Lock()
			defer a.mu.Unlock()
			// The cap as an earlier reply and acknowledged revokes left it.
			a.applyStatLocked(stat(3, base), "mkdir")
			a.caps[ino].Seq = 5
			if tc.replyFirst {
				a.applyStatLocked(stat(6, base|cephCapFileShared), "getattr")
				a.applyPendingLocked()
			}
			a.handleLocked(revoke(7, 6))
			if !tc.replyFirst {
				if len(sent) != 0 || len(a.pending) != 1 || !strings.Contains(a.records[len(a.records)-1].Note, "deferred until the reply that issued seq 6") {
					t.Fatalf("a revoke ahead of its reply was handled: sent %+v pending %d", sent, len(a.pending))
				}
				a.applyStatLocked(stat(6, base|cephCapFileShared), "getattr")
				a.applyPendingLocked()
			}
			c := a.caps[ino]
			if len(a.pending) != 0 || len(sent) != 1 || sent[0].Op != cephmsgr.MDSCapOpUpdate || sent[0].Seq != 7 || sent[0].Caps != base || c.Issued != base || c.Implemented != base {
				t.Fatalf("the Fs revoke was not acknowledged: sent %+v pending %d issued %s implemented %s", sent, len(a.pending), cephCapString(c.Issued), cephCapString(c.Implemented))
			}
		})
	}
	// A push naming the tracked reply, or an older one, is handled at once.
	for _, issue := range []uint32{6, 4} {
		a := newCephFSCapAgent(context.Background(), nil)
		var sent []cephmsgr.MDSCaps
		a.capSend = func(_ context.Context, m cephmsgr.MDSCaps, _ uint64) error {
			sent = append(sent, m)
			return nil
		}
		a.mu.Lock()
		a.applyStatLocked(stat(6, base|cephCapFileShared), "getattr")
		a.handleLocked(revoke(7, issue))
		a.mu.Unlock()
		if len(a.pending) != 0 || len(sent) != 1 || sent[0].Caps != base {
			t.Fatalf("a revoke naming issue %d was deferred or not acknowledged: %+v", issue, sent)
		}
	}
}
