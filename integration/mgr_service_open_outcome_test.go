package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// mgrServiceOpenGate withholds every byte received on a dedicated MGR service
// connection once the client issues its first write of at least threshold
// bytes there. A padded MMgrOpen is the only such write: handshake frames and
// beacons are far smaller. It arms before the bytes leave, so the configure
// push cannot pass first, and nothing is decoded, so CRC and secure modes
// behave alike.
type mgrServiceOpenGate struct {
	threshold int
	mu        sync.Mutex
	bound     bool
	armed     chan struct{} // closed when the padded write is issued
	received  chan struct{} // closed when bytes arrive after it and are withheld
	recvOnce  sync.Once
	issued    atomic.Int32 // padded writes issued
	complete  atomic.Int32 // padded writes accepted in full without an error
	dials     atomic.Int32 // MGR connections opened
}

type mgrServiceOpenGateConn struct {
	*testcluster.LostReplyConn
	gate *mgrServiceOpenGate
}

func (g *mgrServiceOpenGate) wrap(conn net.Conn) net.Conn {
	g.dials.Add(1)
	lost := &testcluster.LostReplyConn{Conn: conn, Armed: &atomic.Bool{}, Closed: make(chan struct{}),
		SignalBlocked: func() { g.recvOnce.Do(func() { close(g.received) }) }}
	return &mgrServiceOpenGateConn{LostReplyConn: lost, gate: g}
}

func (c *mgrServiceOpenGateConn) Write(p []byte) (int, error) {
	padded := len(p) >= c.gate.threshold
	if padded {
		c.gate.issued.Add(1)
		c.gate.mu.Lock()
		if !c.gate.bound {
			c.gate.bound = true
			c.Armed.Store(true)
			close(c.gate.armed)
		}
		c.gate.mu.Unlock()
	}
	n, err := c.LostReplyConn.Write(p)
	if padded && err == nil && n == len(p) {
		c.gate.complete.Add(1)
	}
	return n, err
}

type mgrServiceOpenOutcomeReceipt struct {
	ClientGID              uint64  `json:"client_gid"`
	CanceledOpenReported   bool    `json:"canceled_open_context_report_observed"`
	CanceledOpenClosed     bool    `json:"canceled_open_context_close_acknowledged"`
	PaddedWritesIssued     int32   `json:"padded_writes_issued"`
	PaddedWritesComplete   int32   `json:"padded_writes_complete"`
	ReplyWithheld          bool    `json:"reply_bytes_withheld"`
	UnknownOutcome         bool    `json:"unknown_outcome"`
	DeadlineCause          bool    `json:"deadline_cause"`
	RegisteredDespite      bool    `json:"registered_despite_unknown_outcome"`
	RegisteredGID          uint64  `json:"registered_gid"`
	AbsentSeconds          float64 `json:"absent_seconds"`
	AbsenceObservations    int     `json:"absence_observations"`
	ManagerDialsBeforeOpen int32   `json:"manager_dials_before_explicit_open"`
	ExplicitReopened       bool    `json:"explicit_reopened"`
	Removed                bool    `json:"removed"`
	ManagerDialsAfter      int32   `json:"manager_dials_after_explicit_open"`
}

// testMgrServiceOpenOutcomes covers the two open outcomes the rest of the
// parent does not. First, a successful mgrservice.Open whose context is
// canceled on return keeps its handle: a later report is observed natively and
// the close is acknowledged. Second, an open whose padded MMgrOpen was
// written in full while every byte received afterwards was withheld returns
// *messenger.OutcomeUnknownError with the caller's deadline, and the native
// service dump nonetheless lists the daemon with the padded metadata: an
// unknown outcome includes a registered daemon. The library neither dials the
// MGR again nor writes the open again; with no beacon the daemon expires on
// the MGR's own grace, after which an explicit new call registers the same
// identity. "Written" means one local write returned in full; nothing is
// decoded, so the withheld bytes are not attributed to a configure push.
func testMgrServiceOpenOutcomes(t *testing.T, ctx context.Context, c *control.Client) {
	t.Helper()
	var r mgrServiceOpenOutcomeReceipt
	defer func() {
		data, err := json.MarshalIndent(r, "", "  ")
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "mgr-service-open-outcome.json"), append(data, '\n'))
		}
		if err != nil {
			t.Error("preserve service open outcome receipt", err)
		}
	}()
	const service = "ceph-msgr-open"
	cleanup := func(s *mgrservice.Service) {
		stop, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		_ = s.Close(stop)
	}

	if !t.Run("context_canceled_after_open", func(t *testing.T) {
		daemon := "canceled-context"
		options := mgrservice.Options{Service: service, Daemon: daemon,
			Metadata: map[string]string{"phase": "canceled-context"}, Status: map[string]string{"state": "open"}}
		openCtx, cancelOpen := context.WithCancel(ctx)
		svc, err := mgrservice.Open(openCtx, c, options)
		cancelOpen()
		if err != nil {
			t.Fatal("open", err)
		}
		defer cleanup(svc)
		// The native read gives a canceled open context time to act on the handle.
		if !serviceWatch(t, ctx, service, daemon, "present", options.Metadata, options.Status, nil).ServiceMatched {
			t.Fatal("registration with a canceled open context was not observed natively")
		}
		select {
		case <-svc.Done():
			t.Fatal("canceling the open context ended the handle", svc.Err())
		default:
		}
		status := map[string]string{"state": "after-cancel"}
		if err := svc.Report(ctx, mgrservice.Report{Status: status}); err != nil {
			t.Fatal("report after the open context ended", err)
		}
		r.CanceledOpenReported = serviceWatch(t, ctx, service, daemon, "present", options.Metadata, status, nil).ServiceMatched
		if !r.CanceledOpenReported {
			t.Fatal("report after the open context ended was not observed natively")
		}
		if err := svc.Close(ctx); err != nil {
			t.Fatal("close after the open context ended", err)
		}
		r.CanceledOpenClosed = serviceWatch(t, ctx, service, daemon, "absent", nil, nil, nil).ServiceMatched
		if !r.CanceledOpenClosed {
			t.Fatal("acknowledged close was not followed by native removal")
		}
	}) {
		return
	}

	t.Run("unknown_open", func(t *testing.T) {
		gate := &mgrServiceOpenGate{threshold: 4096, armed: make(chan struct{}), received: make(chan struct{})}
		options := integrationOptions(t)
		options.EnableMgrService = true
		dial := options.DialContext
		options.DialContext = func(call context.Context, network, endpoint string) (net.Conn, error) {
			conn, err := dial(call, network, endpoint)
			if err != nil {
				return nil, err
			}
			if _, role, _ := testcluster.SplitPeer(endpoint); !strings.HasPrefix(role, "mgr.") {
				return conn, nil
			}
			return gate.wrap(conn), nil
		}
		client, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(client)
		daemon := "unknown-open"
		// The oracle compares only bounded short values, so it is given the
		// phase alone; the padding is compared below from its native entry.
		phase := map[string]string{"phase": "unknown-open"}
		metadata := map[string]string{"phase": phase["phase"], "padding": strings.Repeat("p", 16<<10)}
		open, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		svc, err := mgrservice.Open(open, client, mgrservice.Options{Service: service, Daemon: daemon, Metadata: metadata, DisableBeacon: true})
		if svc != nil {
			cleanup(svc)
			t.Fatal("an open with withheld replies returned a handle", err)
		}
		select {
		case <-gate.armed:
		default:
			t.Fatal("the padded open was never written", err)
		}
		select {
		case <-gate.received:
			r.ReplyWithheld = true
		default:
		}
		r.PaddedWritesIssued, r.PaddedWritesComplete = gate.issued.Load(), gate.complete.Load()
		r.UnknownOutcome, r.DeadlineCause = errors.As(err, new(*messenger.OutcomeUnknownError)), errors.Is(err, context.DeadlineExceeded)
		if !r.UnknownOutcome || !r.DeadlineCause || r.PaddedWritesIssued != 1 || r.PaddedWritesComplete != 1 || !r.ReplyWithheld {
			t.Fatal("open with a written MMgrOpen and withheld replies did not end as an unknown outcome", err, r)
		}
		// The MGR registered the daemon although the caller cannot know it.
		visible := serviceWatch(t, ctx, service, daemon, "present", phase, nil, nil)
		var entry struct {
			GID      uint64            `json:"gid"`
			Metadata map[string]string `json:"metadata"`
		}
		if !visible.ServiceMatched || json.Unmarshal(visible.ServiceEntry, &entry) != nil || entry.GID != client.Snapshot().GlobalID ||
			entry.Metadata["padding"] != metadata["padding"] {
			t.Fatal("native service dump lacks the unknown-outcome registration", entry)
		}
		r.ClientGID, r.RegisteredDespite, r.RegisteredGID = client.Snapshot().GlobalID, true, entry.GID
		// Without beacons the MGR drops the daemon on its own grace. Native
		// absence must persist across polls; this is bounded observation, not
		// a count of server executions.
		absence := serviceWatchInput(service, daemon, "absent", nil, nil, nil)
		absence.WaitSeconds, absence.StableSeconds = 90, 3
		gone := nativePool(t, ctx, "servicewatch", absence)
		r.AbsentSeconds, r.AbsenceObservations = gone.ServiceStableSeconds, gone.ServiceObservations
		r.ManagerDialsBeforeOpen = gate.dials.Load()
		if !gone.ServiceMatched || r.AbsentSeconds < 3 || r.ManagerDialsBeforeOpen != 1 || gate.issued.Load() != 1 {
			t.Fatal("unknown-outcome registration did not expire, or the library dialed or opened again", r, gate.issued.Load())
		}
		// Re-registration is an explicit new call; the failed open released
		// the identity, and the gate stays bound to the first connection.
		reopened, err := mgrservice.Open(ctx, client, mgrservice.Options{Service: service, Daemon: daemon,
			Metadata: map[string]string{"phase": "explicit"}, DisableBeacon: true})
		if err != nil {
			t.Fatal("explicit re-registration after an unknown outcome", err)
		}
		defer cleanup(reopened)
		r.ExplicitReopened = serviceWatch(t, ctx, service, daemon, "present", map[string]string{"phase": "explicit"}, nil, nil).ServiceMatched
		if err := reopened.Close(ctx); err != nil {
			t.Fatal("close explicit re-registration", err)
		}
		r.Removed = serviceWatch(t, ctx, service, daemon, "absent", nil, nil, nil).ServiceMatched
		r.ManagerDialsAfter = gate.dials.Load()
		if !r.ExplicitReopened || !r.Removed || r.ManagerDialsAfter != 2 {
			t.Fatal("explicit re-registration or removal did not match", r)
		}
		t.Logf("unknown open: one padded write, withheld reply, unknown outcome with the caller deadline; native registration GID %d, expiry after %.1fs stable absence over %d polls, explicit reopen and removal",
			r.RegisteredGID, r.AbsentSeconds, r.AbsenceObservations)
	})
}
