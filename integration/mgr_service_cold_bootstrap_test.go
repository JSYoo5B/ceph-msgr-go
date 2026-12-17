package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type coldBootstrapDials struct {
	mu        sync.Mutex
	endpoints []string
	overflow  bool
}

type coldBootstrapDialCounts struct {
	Total        int  `json:"total"`
	MON          int  `json:"mon"`
	MGR          int  `json:"mgr"`
	Unclassified int  `json:"unclassified"`
	Overflow     bool `json:"overflow"`
}

func (d *coldBootstrapDials) record(endpoint string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.endpoints) == 256 {
		d.overflow = true
		return
	}
	d.endpoints = append(d.endpoints, endpoint)
}

// Classify every attempt against authenticated map endpoints, including MGRs
// created after the fixture exported its initial MON-only peer inventory.
func (d *coldBootstrapDials) counts(monitors, managers []string) coldBootstrapDialCounts {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := coldBootstrapDialCounts{Total: len(d.endpoints), Overflow: d.overflow}
	for _, endpoint := range d.endpoints {
		switch {
		case slices.Contains(monitors, endpoint):
			c.MON++
		case slices.Contains(managers, endpoint):
			c.MGR++
		default:
			c.Unclassified++
		}
	}
	return c
}

func TestColdBootstrapDialAttributionIncludesLaterManager(t *testing.T) {
	var d coldBootstrapDials
	mon, mgr := []string{"127.0.0.1:3300"}, []string{"127.0.0.2:6800"}
	d.record(mon[0])
	if got := d.counts(mon, nil); got.MON != 1 || got.MGR != 0 || got.Unclassified != 0 {
		t.Fatal(got)
	}
	d.record(mgr[0])
	if got := d.counts(mon, nil); got.Unclassified != 1 || got.Total != 2 {
		t.Fatal("later endpoint was discarded", got)
	}
	if got := d.counts(mon, mgr); got.MGR != 1 || got.MON != 1 || got.Unclassified != 0 {
		t.Fatal(got)
	}
	for i := 0; i < 255; i++ {
		d.record(mon[0])
	}
	if got := d.counts(mon, mgr); !got.Overflow || got.Total != 256 {
		t.Fatal("overflow hidden", got)
	}
}

// A distinct closed fixture starts with no MGR processes and no OSDs. The native
// MON map, every dial attempt and renewed MON ticket precede one explicit
// activation. Before it, deadline, cancellation and Close are known pre-send
// failures and every dial must be attributed to an authenticated MON endpoint;
// unknown endpoints are never discarded to infer zero MGR dials. The fixture
// creates MGRs once through start-mgrs (an uncertain activation is not
// replayed), the pending open then completes, and the acknowledged close must
// be followed by stable native absence. Host relay mode is not admitted: its
// startup-only target allowlist lacks the later MGR endpoints. Other platforms,
// modes, topologies and service failover after registration are not covered.
//
//spec:live MGR service registration
//scenario:row mgr-service.aes256k.ip4.container.managers-0.t-mgrservicecoldbootstrap key=aes256k service=aes256k family=4 runtime=container managers=0 mgr_service=1
//scenario:covers CLIENT to MON/MGR
//fixture:isolated starts MGRs on a zero-MGR fixture through start-mgrs; never returns to no MGR
func TestCephMgrServiceColdBootstrapIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_TEST_MGR_SERVICE") != "1" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "0" || os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("requires the closed zero-initial-MGR service fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	receipt := struct {
		Initial, Active                                                          mgrServiceNativeMap
		Before, After                                                            coldBootstrapDialCounts
		Renewed, KnownDeadline, KnownCancel, KnownClose, CanceledAbsent, Removed bool
		TicketBefore, TicketAfter                                                time.Time
		GlobalID                                                                 uint64
	}{}
	t.Cleanup(func() {
		data, err := json.MarshalIndent(receipt, "", "  ")
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(controlDir, "mgr-service-cold-bootstrap.json"), append(data, '\n'))
		}
		if err != nil {
			t.Error("preserve cold-bootstrap receipt", err)
		}
	})
	initialNative := nativePool(t, ctx, "mgrstate", map[string]any{}).ManagerMap
	if initialNative == nil || initialNative.Epoch == 0 || initialNative.Available || initialNative.GID != 0 || initialNative.Name != "" {
		t.Fatal("fixture did not start without a native MGR", initialNative)
	}
	receipt.Initial = *initialNative
	var dials coldBootstrapDials
	options := integrationOptions(t)
	options.EnableMgrService = true
	dial := options.DialContext
	options.DialContext = func(call context.Context, network, address string) (net.Conn, error) {
		dials.record(address)
		return dial(call, network, address)
	}
	client, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(client)
	initial := waitClientState(t, client, ctx, func(s control.State) bool {
		return s.Monitor.Ready && s.Manager.MapEpoch >= initialNative.Epoch && !s.Manager.Available
	})
	receipt.GlobalID = initial.GlobalID
	const service = "ceph-msgr-cold"
	identity := func(daemon string) mgrservice.Options {
		return mgrservice.Options{Service: service, Daemon: daemon, Metadata: map[string]string{"phase": daemon}}
	}
	type opened struct {
		svc *mgrservice.Service
		err error
	}
	start := func(c *control.Client, call context.Context, daemon string) <-chan opened {
		t.Helper()
		entered := &mgrServiceWaitContext{Context: call, entered: make(chan struct{})}
		result := make(chan opened, 1)
		go func() { s, e := mgrservice.Open(entered, c, identity(daemon)); result <- opened{s, e} }()
		select {
		case <-entered.entered:
		case <-ctx.Done():
			t.Fatal("setup did not enter", daemon, ctx.Err())
		}
		return result
	}
	known := func(result <-chan opened, want error) bool {
		t.Helper()
		select {
		case got := <-result:
			if got.svc != nil || !errors.Is(got.err, want) || errors.As(got.err, new(*messenger.OutcomeUnknownError)) {
				t.Fatal("unsent setup lost its known result", got.err)
			}
			return true
		case <-ctx.Done():
			t.Fatal("setup did not finish", ctx.Err())
			return false
		}
	}
	deadline, stopDeadline := context.WithTimeout(ctx, 200*time.Millisecond)
	receipt.KnownDeadline = known(start(client, deadline, "deadline"), context.DeadlineExceeded)
	stopDeadline()
	cancelCtx, stopCancel := context.WithCancel(ctx)
	canceled := start(client, cancelCtx, "cancel")
	stopCancel()
	receipt.KnownCancel = known(canceled, context.Canceled)
	closing, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(closing)
	closed := start(closing, ctx, "client-close")
	if err := closing.Close(); err != nil {
		t.Fatal(err)
	}
	receipt.KnownClose = known(closed, messenger.ErrClosed)
	waiting := start(client, ctx, "waiting")
	receipt.TicketBefore = client.Snapshot().AuthTicket.Expires
	if receipt.TicketBefore.IsZero() {
		t.Fatal("pending setup has no initial MON auth ticket")
	}
	// A genuine MON renewal must complete while the service setup waits and
	// without using the shared MGR setup gate for a preparation probe.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for !client.Snapshot().AuthTicket.Expires.After(receipt.TicketBefore) {
		if err := client.WaitMonReady(ctx); err != nil {
			t.Fatal(err)
		}
		result, err := client.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		if err != nil || !json.Valid(result.Data) {
			t.Fatal("MON unavailable before activation", err)
		}
		select {
		case got := <-waiting:
			t.Fatal("service returned before activation", got.err)
		case <-ctx.Done():
			t.Fatal("MON renewal absent", ctx.Err())
		case <-ticker.C:
		}
	}
	receipt.TicketAfter = client.Snapshot().AuthTicket.Expires
	receipt.Renewed = receipt.TicketAfter.After(receipt.TicketBefore)
	before := nativePool(t, ctx, "mgrstate", map[string]any{}).ManagerMap
	if before == nil || before.Available || before.GID != 0 || before.Name != "" {
		t.Fatal("manager appeared before activation", before)
	}
	receipt.Before = dials.counts(initial.Monitor.Endpoints, nil)
	if receipt.Before.MON == 0 || receipt.Before.MGR != 0 || receipt.Before.Unclassified != 0 || receipt.Before.Overflow {
		t.Fatal("pre-activation dial evidence is incomplete", receipt.Before)
	}
	// This marker is submitted once. The fixture adds its owned MGRs once;
	// unknown activation is never retried by this test.
	if err := testcluster.WritePublicEvidence(filepath.Join(controlDir, "start-mgrs"), nil); err != nil {
		t.Fatal(err)
	}
	var svc *mgrservice.Service
	select {
	case got := <-waiting:
		if got.err != nil || got.svc == nil {
			t.Fatal("pending service failed after activation", got.err)
		}
		svc = got.svc
	case <-ctx.Done():
		t.Fatal("activation did not release pending service", ctx.Err())
	}
	closeAttempted := false
	defer func() {
		if !closeAttempted {
			closeAttempted = true
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if err := svc.Close(cleanup); err != nil {
				t.Error("service close cleanup", err)
			}
		}
	}()
	active := waitClientState(t, client, ctx, func(s control.State) bool { return s.Manager.Available && len(s.Manager.Endpoints) > 0 })
	nativeActive := nativePool(t, ctx, "mgrstate", map[string]any{}).ManagerMap
	if nativeActive == nil || !nativeActive.Available || nativeActive.Name != active.Manager.Name || nativeActive.GID != active.Manager.GlobalID {
		t.Fatal("active MGR differs from native identity", nativeActive)
	}
	receipt.Active = *nativeActive
	receipt.After = dials.counts(initial.Monitor.Endpoints, active.Manager.Endpoints)
	if receipt.After.MGR != 1 || receipt.After.Unclassified != 0 || receipt.After.Overflow {
		t.Fatal("late MGR endpoint was not attributed", receipt.After)
	}
	if svc.Configure().StatsPeriod < 0 {
		t.Fatal("invalid configure period")
	}
	visible := serviceWatch(t, ctx, service, "waiting", "present", map[string]string{"phase": "waiting"}, nil, nil)
	var entry struct {
		GID uint64 `json:"gid"`
	}
	if !visible.ServiceMatched || json.Unmarshal(visible.ServiceEntry, &entry) != nil || entry.GID != initial.GlobalID {
		t.Fatal("native registration identity mismatch")
	}
	receipt.CanceledAbsent = true
	for _, daemon := range []string{"deadline", "cancel", "client-close"} {
		request := serviceWatchInput(service, daemon, "absent", nil, nil, nil)
		request.WaitSeconds = 5
		request.StableSeconds = 1
		if !nativePool(t, ctx, "servicewatch", request).ServiceMatched {
			receipt.CanceledAbsent = false
			t.Fatal("canceled identity appeared", daemon)
		}
	}
	closeAttempted = true
	if err := svc.Close(ctx); err != nil {
		t.Fatal("close not acknowledged", err)
	}
	absent := serviceWatchInput(service, "waiting", "absent", nil, nil, nil)
	absent.WaitSeconds = 90
	absent.StableSeconds = 2
	receipt.Removed = nativePool(t, ctx, "servicewatch", absent).ServiceMatched
	if !receipt.Removed {
		t.Fatal("registration remained after close")
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal("marshal cold-bootstrap receipt", err)
	}
	t.Logf("MGR_COLD_BOOTSTRAP %s", data)
	t.Logf("cold bootstrap native map epochs=%d->%d; MON renewal before activation; known deadline/cancel/Close; attributed dials before=%+v after=%+v; client GID=%d, MGR=%s/%d; native registration absent after close", receipt.Initial.Epoch, receipt.Active.Epoch, receipt.Before, receipt.After, initial.GlobalID, active.Manager.Name, active.Manager.GlobalID)
}
