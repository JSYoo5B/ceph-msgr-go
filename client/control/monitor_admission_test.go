package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// These fixtures call Core.ConnectMonitor themselves. Keep the autonomous
// supervisor from installing a competing candidate while that call is pending.
// Production MON setup has one owner: bootstrap, followed by the supervisor.
type monitorAdmissionOwnerContextKey struct{}

func monitorAdmissionClient(t *testing.T, candidate func(func(message.Message) error) error) (*Client, context.Context, <-chan struct{}, *atomic.Uint32) {
	t.Helper()
	options := mockOptions(t, 20, [16]byte{1})
	// Decoding and admission failures must be observed without imposing the
	// short wait used by the intentionally missing-MonMap scenario below.
	options.ConnectTimeout = time.Second
	started := make(chan struct{})
	var monitors, mutations atomic.Uint32
	var autonomous, mapWrites, delivered, deliveryFailures atomic.Uint32
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("MON admission fixture: owned_attempts=%d blocked_autonomous=%d candidate_map_writes=%d delivered=%d write_failures=%d", monitors.Load(), autonomous.Load(), mapWrites.Load(), delivered.Load(), deliveryFailures.Load())
		}
	})
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		cfg := clienttest.Peer{Action: clienttest.ControlScript, Role: uint8(ceph.EntityTypeMon), Release: 20, FSID: [16]byte{1}}
		if strings.HasSuffix(endpoint, ":6800") {
			cfg = clienttest.Peer{Role: uint8(ceph.EntityTypeMgr), ID: 99, Action: clienttest.ControlScript}
			cfg.Command = func(m message.Message) {
				if strings.Contains(string(m.Front), "block mutation") && mutations.Add(1) == 1 {
					close(started)
				}
			}
		} else if strings.HasSuffix(endpoint, ":6809") {
			cfg = clienttest.Peer{Role: uint8(ceph.EntityTypeMgr), ID: 108, Action: clienttest.ControlScript}
		} else if strings.HasSuffix(endpoint, ":3300") {
			if ctx.Value(monitorAdmissionOwnerContextKey{}) != started {
				autonomous.Add(1)
				return nil, errors.New("MON admission fixture requires its explicit owner context")
			}
			if monitors.Add(1) > 1 {
				cfg.Release = 0
				cfg.InitialMaps = func(send func(message.Message) error) error {
					return candidate(func(m message.Message) error {
						mapWrites.Add(1)
						err := send(m)
						if err == nil {
							delivered.Add(1)
						} else {
							deliveryFailures.Add(1)
						}
						return err
					})
				}
			}
		} else {
			return nil, errors.New("unverified MGR map selected an unexpected endpoint")
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, cfg)
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	ctx = context.WithValue(ctx, monitorAdmissionOwnerContextKey{}, started)
	t.Cleanup(cancel)
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal(err)
	}
	return c, ctx, started, &mutations
}

func pendingAdmissionMutation(t *testing.T, c *Client, ctx context.Context, started <-chan struct{}) (context.CancelFunc, <-chan error) {
	t.Helper()
	operation, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	finished := make(chan error, 1)
	go func() {
		_, err := c.MgrCommand(operation, ceph.Command{JSON: []byte(`{"prefix":"block mutation"}`), Input: []byte{0, 255, 1}})
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("existing MGR did not receive the mutation", ctx.Err())
	}
	return cancel, finished
}

func admissionResult(t *testing.T, ctx context.Context, finished <-chan error) error {
	t.Helper()
	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
		t.Fatal("admission operation did not complete", ctx.Err())
		return ctx.Err()
	}
}

func dialManagerMapFirst(t *testing.T, front []byte) (*Client, context.Context) {
	t.Helper()
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if !strings.HasSuffix(endpoint, ":3300") {
			return dial(ctx, network, endpoint)
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, Role: uint8(ceph.EntityTypeMon), FSID: [16]byte{1}, InitialMaps: func(send func(message.Message) error) error {
			if err := send(message.Message{Type: ceph.MgrMapMessage, Front: front}); err != nil {
				return err
			}
			return send(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(20, [16]byte{1})})
		}})
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal("valid mgrmap-first bootstrap failed", err)
	}
	t.Cleanup(func() { cleanuptest.Close(c) })
	return c, ctx
}

func TestDialAcceptsManagerMapBeforeMonitorMap(t *testing.T) {
	c, ctx := dialManagerMapFirst(t, clienttest.MgrMap(1, 99, 6800))
	if state := c.Snapshot(); !state.Monitor.Ready || state.Manager.GlobalID != 99 || state.Manager.MapEpoch != 1 {
		t.Fatal("Dial returned before publishing the buffered MGR map", state)
	}
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal("buffered map did not discover the MGR", err)
	}
	input := []byte{0, 255, 1}
	result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`), Input: input})
	if err != nil || !bytes.Equal(result.Data, input) || result.Message != "status text" {
		t.Fatal("discovered MGR lost the raw command result", result, err)
	}
}

func TestRejectedMonitorDoesNotPublishUnverifiedManagerMap(t *testing.T) {
	for _, failure := range []string{"FSID", "release", "malformed", "missing", "timeout"} {
		t.Run(failure, func(t *testing.T) {
			missingMonMap := make(chan struct{})
			candidate := func(send func(message.Message) error) error {
				if err := send(message.Message{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(9, 4000, 6810)}); err != nil {
					return err
				}
				mon := clienttest.MonMap(20, [16]byte{1})
				switch failure {
				case "FSID":
					mon = clienttest.MonMap(20, [16]byte{2})
				case "release":
					mon = clienttest.MonMap(16, [16]byte{1})
				case "malformed":
					mon = []byte{0}
				case "missing":
					return io.EOF
				case "timeout":
					close(missingMonMap)
					return nil // The live authenticated peer never sends MonMap.
				}
				return send(message.Message{Type: ceph.MonMapMessage, Front: mon})
			}
			c, ctx, started, mutations := monitorAdmissionClient(t, candidate)
			cancel, finished := pendingAdmissionMutation(t, c, ctx, started)
			before := c.Snapshot()
			c.core.Mu.Lock()
			mon, mgr := c.core.Mon, c.core.Mgr
			c.core.Mu.Unlock()
			admissionCtx := ctx
			stopAdmission := func() {}
			if failure == "timeout" {
				admissionCtx, stopAdmission = context.WithTimeout(ctx, 500*time.Millisecond)
			}
			admissionErr := c.core.ConnectMonitor(admissionCtx)
			stopAdmission()
			want := map[string]error{"release": ceph.ErrRelease, "malformed": message.ErrFrame, "timeout": context.DeadlineExceeded}
			if failure == "FSID" {
				if !errors.Is(admissionErr, ceph.ErrFSIDMismatch) {
					t.Fatal("expected candidate FSID mismatch", admissionErr)
				}
			} else if failure == "missing" {
				// The peer closes its pipe after the MgrMap. Either the
				// subscription write or the MonMap read sees the close first.
				if !errors.Is(admissionErr, io.EOF) && !errors.Is(admissionErr, io.ErrClosedPipe) {
					t.Fatal("expected peer close before MonMap", admissionErr)
				}
			} else if !errors.Is(admissionErr, want[failure]) {
				t.Fatalf("expected %v, got %v", want[failure], admissionErr)
			}
			if failure == "timeout" {
				select {
				case <-missingMonMap:
				default:
					t.Fatal("candidate timed out before its authenticated MGR map was delivered", admissionErr)
				}
			}
			after := c.Snapshot()
			c.core.Mu.Lock()
			monRestored, mgrPreserved := c.core.Mon == mon && c.core.MonReady, c.core.Mgr == mgr
			c.core.Mu.Unlock()
			if !monRestored || !mgrPreserved || after.Manager.GlobalID != before.Manager.GlobalID || after.Manager.MapEpoch != before.Manager.MapEpoch || mgr.Err() != nil {
				t.Fatal("rejected candidate changed the accepted MGR", failure, monRestored, mgrPreserved, before.Manager.GlobalID, after.Manager.GlobalID, mgr.Err())
			}
			select {
			case err := <-finished:
				t.Fatal("rejected candidate terminated an existing mutation", err)
			default:
			}
			if result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil || !json.Valid(result.Data) {
				t.Fatal("accepted MGR was unusable after candidate rejection", err)
			}
			cancel()
			var unknown *messenger.OutcomeUnknownError
			if err := admissionResult(t, ctx, finished); !errors.Is(err, context.Canceled) || !errors.As(err, &unknown) || mutations.Load() != 1 {
				t.Fatal("existing mutation lost local cancellation or was replayed", err, mutations.Load())
			}
		})
	}
}

func TestMonitorAdmissionPublishesLatestBufferedManagerMap(t *testing.T) {
	synctest.Test(t, testMonitorAdmissionPublishesLatestBufferedManagerMap)
}

func testMonitorAdmissionPublishesLatestBufferedManagerMap(t *testing.T) {
	early, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	c, ctx, started, mutations := monitorAdmissionClient(t, func(send func(message.Message) error) error {
		for _, mgr := range []message.Message{
			{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(3, 102, 6803)},
			{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(9, 108, 6809)},
			{Type: ceph.MgrMapMessage, Front: clienttest.MgrMap(4, 103, 6804)},
		} {
			if err := send(mgr); err != nil {
				return err
			}
		}
		close(early)
		<-release
		return send(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(20, [16]byte{1})})
	})
	_, mutation := pendingAdmissionMutation(t, c, ctx, started)
	c.core.Mu.Lock()
	oldMonitor := c.core.Mon
	c.core.Mu.Unlock()
	connected := make(chan error, 1)
	go func() { connected <- c.core.ConnectMonitor(ctx) }()
	select {
	case <-early:
	case <-ctx.Done():
		t.Fatal("candidate did not send mgrmap-first subscriptions", ctx.Err())
	}
	synctest.Wait()
	select {
	case err := <-mutation:
		t.Fatal("unverified early MGR maps interrupted a valid mutation", err)
	default:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if c.Snapshot().Manager.GlobalID != 99 {
		t.Fatal("early map escaped the candidate admission gate")
	}
	select {
	case release <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("candidate could not finish its MonMap", ctx.Err())
	}
	if err := admissionResult(t, ctx, connected); err != nil {
		t.Fatal("valid mgrmap-first candidate could not connect", err)
	}
	state := c.Snapshot()
	if state.Manager.GlobalID != 108 || state.Manager.MapEpoch != 9 || state.Manager.Ready {
		t.Fatal("candidate did not publish its highest buffered MGR epoch", state.Manager)
	}
	var unknown *messenger.OutcomeUnknownError
	if err := admissionResult(t, ctx, mutation); !errors.Is(err, ErrManagerChanged) || !errors.As(err, &unknown) || mutations.Load() != 1 {
		t.Fatal("admitted MGR change lost uncertainty or replayed a mutation", err, mutations.Load())
	}
	for _, front := range [][]byte{clienttest.MgrMap(100, 4000, 6810), {0}} {
		if accepted, err := c.core.HandleMap(oldMonitor, message.Message{Type: ceph.MgrMapMessage, Front: front}); accepted != nil || err != nil {
			t.Fatal("retired monitor's manager update was processed", accepted, err)
		}
	}
	if state := c.Snapshot(); state.Manager.GlobalID != 108 || state.Manager.MapEpoch != 9 {
		t.Fatal("retired monitor replaced the admitted MGR map", state.Manager)
	}
	if result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil || !json.Valid(result.Data) {
		t.Fatal("highest buffered MGR map could not route a new command", err)
	}
}

func TestMalformedManagerMapBeforeMonitorAdmissionFailsSession(t *testing.T) {
	c, ctx, _, _ := monitorAdmissionClient(t, func(send func(message.Message) error) error {
		return send(message.Message{Type: ceph.MgrMapMessage, Front: []byte{0}})
	})
	before := c.Snapshot()
	if err := c.core.ConnectMonitor(ctx); !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("early invalid MGR map lost protocol/decode provenance", err)
	}
	after := c.Snapshot()
	if !after.Manager.Ready || after.Manager.GlobalID != before.Manager.GlobalID {
		t.Fatal("early invalid MGR map damaged the accepted session")
	}
}

func legacyManagerMap(epoch uint32) []byte {
	return clienttest.MgrMapAddresses(epoch, 99, []ceph.Address{{Type: ceph.AddressLegacy, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}})
}

func TestDialAcceptsLegacyManagerBeforeMonitorMap(t *testing.T) {
	c, ctx := dialManagerMapFirst(t, legacyManagerMap(1))
	if err := c.WaitMgrReady(ctx); !errors.Is(err, cephmgr.ErrNoMsgr2Address) {
		t.Fatal(err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyManagerRetiresOnlyManager(t *testing.T) {
	c, ctx, peers := subscriptionFixture(t)
	p := nextSubscriptionPeer(t, ctx, peers)
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal(err)
	}
	stream, err := c.WatchConfig(ctx, ConfigOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	p.registration(t, ctx, c.options.Identity)
	p.send(t, ctx, message.Message{Type: ceph.MgrMapMessage, Version: 1, Front: legacyManagerMap(2)})
	m, err := c.WaitMgrMap(ctx, 1)
	if err != nil || m.MapEpoch != 2 || !m.Available || m.Ready || m.GlobalID != 99 || len(m.Endpoints) != 0 {
		t.Fatal(m, err)
	}
	cmd := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}
	for _, route := range publicLimitCalls(c) {
		if strings.HasPrefix(route.name, "Mgr") {
			result, err := route.call(ctx, cmd)
			publicLimitKnown(t, result, err, cephmgr.ErrNoMsgr2Address)
		}
	}
	p.send(t, ctx, configTestMessage("key", "value"))
	logTestBarrier(t, ctx, c)
	if got, err := stream.Next(ctx); err != nil || got["key"] != "value" {
		t.Fatal(got, err)
	}
	p.send(t, ctx, message.Message{Type: ceph.MgrMapMessage, Version: 1, Front: clienttest.MgrMap(3, 99, 6800)})
	if _, err := c.WaitMgrMap(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MgrCommand(ctx, cmd); err != nil {
		t.Fatal(err)
	}
}
