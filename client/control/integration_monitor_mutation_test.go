package control_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// One applied MON command whose reply is withheld. Binary config-key set A is
// sent once; the MON acknowledges it only after the update commits
// (ceph/ceph/blob/v20.2.4/src/mon/KVMonitor.cc), and an independent native
// librados read sees A while the caller is pending. A second Go caller writes
// B, the original MON is restarted, and the original caller must end with
// messenger.OutcomeUnknownError while a fresh read on another MON and the native read
// both keep B: A was written locally once and not replayed. The key is a
// random token proven absent before it is claimed. Local writes are not
// server execution counts; exactly-once execution is not claimed.
//
//scenario:covers CLIENT to MON/MGR
//fixture:shareable restarts one MON (control waits for 3-MON quorum); its config-key is removed and checked absent in cleanup
func TestCephAppliedMonitorMutationIsNotReplayedIntegration(t *testing.T) {
	observer, ctx := fixtureClient(t, 2*time.Minute)
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	token := fmt.Sprintf("%x", nonce)
	key := "native-mon-no-replay-" + token
	newCommand := func(prefix string) ceph.Command {
		encoded, _ := json.Marshal(map[string]string{"prefix": prefix, "key": key})
		return ceph.Command{JSON: encoded}
	}
	initial, err := observeNativeMonOutcome(ctx, controlDir, token, "initial")
	if err != nil || initial.Result.Code != -2 {
		t.Fatal("native initial absence did not establish ownership", initial.Result.Code, err)
	}
	t.Log(monOutcomeResultSummary(initial))
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 35*time.Second)
		defer cancel()
		receipt, err := observeNativeMonOutcome(cleanup, controlDir, token, "cleanup")
		if err != nil {
			t.Error("native cleanup did not return a confirmed removal and fresh absence; outcome remains uncertain, no retry", err)
			return
		}
		if receipt.Removal == nil || receipt.Removal.Code != 0 || receipt.Result.Code != -2 {
			t.Error("native cleanup failed its independent absence check", receipt)
			return
		}
		t.Logf("native cleanup submitted once: signed removal=%d status=%q; %s", receipt.Removal.Code, receipt.Removal.Status, monOutcomeResultSummary(receipt))
	}()
	options := controltest.NativeOptions(t)
	dial := options.DialContext
	var rejectedPort atomic.Value
	rejectedPort.Store("")
	var writes atomic.Int32
	var connectionID atomic.Uint64
	probe := &monOutcomeWrites{}
	var mu sync.Mutex
	connections := make(map[string]*testcluster.LostReplyConn)
	blocked := make(chan struct{})
	var blockOnce sync.Once
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(endpoint)
		if role == rejectedPort.Load().(string) {
			return nil, net.ErrClosed
		}
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		stalled := &testcluster.LostReplyConn{Conn: conn, Armed: &atomic.Bool{}, Closed: make(chan struct{}), SignalBlocked: func() { blockOnce.Do(func() { close(blocked) }) }}
		mu.Lock()
		connections[endpoint] = stalled
		mu.Unlock()
		identified := &monOutcomeConn{Conn: stalled, record: probe, connection: connectionID.Add(1), peer: role}
		return &commandWriteProbe{Conn: identified, writes: &writes}, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	probe.enabled.Store(options.ConnectionMode == messenger.CRCMode)
	originalGlobalID := client.Of(c).SnapshotAuth().GlobalID
	client.Of(c).Mu.Lock()
	old := client.Of(c).Mon
	endpoint := old.RemoteAddr().String()
	client.Of(c).Mu.Unlock()
	_, role, _ := testcluster.SplitPeer(endpoint)
	name := map[string]string{"mon.a": "a", "mon.b": "b", "mon.c": "c"}[role]
	mu.Lock()
	stalled := connections[endpoint]
	mu.Unlock()
	if name == "" || stalled == nil {
		t.Fatal("could not identify the authenticated fixture MON", endpoint)
	}
	stalled.Armed.Store(true)
	input := bytes.Repeat(append([]byte("applied MON mutation; "), 0, 0xff), 2048)
	mutation := newCommand("config-key set")
	mutation.Input = input
	client.Of(c).Mu.Lock()
	fsid := client.Of(c).FSID
	client.Of(c).Mu.Unlock()
	mutationFront := command.CommandMessage(false, fsid, []string{string(mutation.JSON)}, input).Front
	var originalResult ceph.Result
	finished := make(chan error, 1)
	go func() { var err error; originalResult, err = c.MonCommand(ctx, mutation); finished <- err }()
	applied := requireNativeMonValue(t, ctx, controlDir, token, "applied", input, finished)
	t.Log(monOutcomeResultSummary(applied))
	select {
	case <-blocked:
	case err := <-finished:
		t.Fatal("applied MON mutation did not lose its reply", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var submitted monOutcomeWrite
	var identity monOutcomeIdentity
	if options.ConnectionMode == messenger.CRCMode {
		submitted = requireMonOutcomeWrite(t, probe, mutationFront, input)
		if submitted.Peer != role || originalGlobalID == 0 {
			t.Fatal("original CRC command lacks its authenticated MON binding")
		}
		identity = monOutcomeIdentity{OriginalGlobalID: originalGlobalID, Submitted: submitted}
		writeMonOutcomeIdentity(t, controlDir, identity)
		t.Logf("original CRC MON submission: peer=%s connection=%d global_id=%d tid=%d sequence=%d complete_local_write=true blocked_receive=true", role, submitted.Connection, originalGlobalID, submitted.Transaction, submitted.Sequence)
	}
	overwrite := newCommand("config-key set")
	overwrite.Input = append([]byte("independent overwrite survives MON replacement"), 0, 0xfe)
	if _, err := observer.MonCommand(ctx, overwrite); err != nil {
		t.Fatal("commit the independent overwrite", err)
	}
	overwritten := requireNativeMonValue(t, ctx, controlDir, token, "overwritten", overwrite.Input, finished)
	t.Log(monOutcomeResultSummary(overwritten))
	if writes.Load() != 1 {
		t.Fatal("more than one local padded mutation write before MON replacement", writes.Load())
	}
	// Restart the real daemon, then release the intentionally withheld receive.
	// Exclude its endpoint so recovery must authenticate a different MON.
	rejectedPort.Store(role)
	if err := testcluster.RestartMonitor(ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), name); err != nil {
		t.Fatal("restart the MON that applied the unanswered mutation", err)
	}
	_ = stalled.Close()
	select {
	case err := <-finished:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) {
			t.Fatal("applied MON mutation lost its unknown outcome on connection replacement", err)
		}
		if originalResult.Code != 0 || originalResult.Message != "" || len(originalResult.Data) != 0 {
			t.Fatal("unanswered mutation unexpectedly gained an acknowledged server result", originalResult)
		}
		t.Log("original caller retained messenger.OutcomeUnknownError; later native observations do not acknowledge it")
		if options.ConnectionMode == messenger.CRCMode {
			identity.OutcomeUnknown = true
			writeMonOutcomeIdentity(t, controlDir, identity)
		}
	case <-ctx.Done():
		t.Fatal("MON replacement did not release the pending mutation", ctx.Err())
	}
	result, err := c.MonCommand(ctx, newCommand("config-key get"))
	if err != nil || !bytes.Equal(result.Data, overwrite.Input) || writes.Load() != 1 {
		t.Fatal("fresh MON replayed the applied mutation", err, writes.Load())
	}
	client.Of(c).Mu.Lock()
	current := client.Of(c).Mon
	client.Of(c).Mu.Unlock()
	if current == old || current.RemoteAddr().String() == endpoint {
		t.Fatal("recovery did not authenticate a different MON")
	}
	recovered := requireNativeMonValue(t, ctx, controlDir, token, "recovered", overwrite.Input, nil)
	t.Log(monOutcomeResultSummary(recovered))
	if options.ConnectionMode == messenger.CRCMode {
		if after := requireMonOutcomeWrite(t, probe, mutationFront, input); after != submitted {
			t.Fatal("original mutation identity changed after recovery")
		}
		read := newCommand("config-key get")
		readFront := command.CommandMessage(false, fsid, []string{string(read.JSON)}, nil).Front
		observed := requireMonOutcomeWrite(t, probe, readFront, nil)
		if observed.Connection == submitted.Connection || observed.Peer == submitted.Peer {
			t.Fatal("recovery read did not use another authenticated MON connection")
		}
		identity.Recovery, identity.RecoveryGlobalID = &observed, client.Of(c).SnapshotAuth().GlobalID
		writeMonOutcomeIdentity(t, controlDir, identity)
		t.Logf("recovery CRC MON read: peer=%s connection=%d global_id=%d tid=%d sequence=%d; original local mutation writes=1", observed.Peer, observed.Connection, client.Of(c).SnapshotAuth().GlobalID, observed.Transaction, observed.Sequence)
	} else {
		t.Log("secure mode: native state and padded local write count checked; CRC transaction receipt is unavailable")
	}
	t.Logf("MON %s restarted after applying an unanswered mutation; padded local writes=%d; distinct native overwrite preserved (not a server execution count)", name, writes.Load())
}
