package mgrservice

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// serviceMGR is a synthetic MGR for service registration. It shares the Go
// frame codec, so it checks client behavior and routing, not wire compatibility;
// the byte layouts are pinned separately in
// internal/proto/mgr.TestMgrServiceNativeVectors.
type serviceMGR struct {
	mu        sync.Mutex
	received  []message.Message
	period    uint32 // seconds in the configure push
	silent    bool   // never answers the open
	ack       bool   // echoes MMgrClose
	closeConn bool   // drops the connection after the open
	connects  int
	// Test-only report payloads request pushes on this exact service connection.
	reconfigure map[string][]message.Message
}

func (m *serviceMGR) messages(typ uint16) []message.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []message.Message
	for _, got := range m.received {
		if got.Type == typ {
			out = append(out, got)
		}
	}
	return out
}

func (m *serviceMGR) handle(got message.Message, send func(message.Message) error) (bool, error) {
	switch got.Type {
	case ceph.MgrOpenMessage, ceph.MgrUpdateMessage, ceph.MgrReportMessage, ceph.MgrCloseMessage:
	default:
		return false, nil
	}
	m.mu.Lock()
	m.received = append(m.received, got)
	period, silent, ack, drop := m.period, m.silent, m.ack, m.closeConn
	pushes := m.reconfigure[string(got.Front)]
	m.mu.Unlock()
	switch {
	case got.Type == ceph.MgrOpenMessage && drop:
		return true, net.ErrClosed
	case got.Type == ceph.MgrOpenMessage && !silent:
		return true, send(serviceConfigure(period, 3))
	case got.Type == ceph.MgrCloseMessage && ack:
		return true, send(message.Message{Type: ceph.MgrCloseMessage, Version: 1, CompatVersion: 1, Front: got.Front})
	}
	for _, push := range pushes {
		if err := send(push); err != nil {
			return true, err
		}
	}
	return true, nil
}

func serviceConfigure(period, threshold uint32) message.Message {
	front := binary.LittleEndian.AppendUint32(nil, period)
	front = binary.LittleEndian.AppendUint32(front, threshold)
	front = binary.LittleEndian.AppendUint32(front, 0)
	front = append(front, 0)
	return message.Message{Type: ceph.MgrConfigureMessage, Version: 4, CompatVersion: 1, Front: front}
}

func serviceOptions(t *testing.T, peerMGR *serviceMGR) control.Options {
	t.Helper()
	return serviceCluster(t, peerMGR, 20, 20)
}
func serviceCluster(t *testing.T, peerMGR *serviceMGR, mon, manager byte) control.Options {
	t.Helper()
	options := mockOptions(t, mon, [16]byte{1})
	key, credential := clienttest.AESCredential(t)
	options.Key, options.DialContext = key, clienttest.DialerWithCredential(t, mon, [16]byte{1}, credential)
	options.EnableMgrService = true
	base := options.DialContext
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		var id uint64
		switch {
		case strings.HasSuffix(endpoint, ":6800"):
			id = 99
		case strings.HasSuffix(endpoint, ":6801"):
			id = 100
		default:
			return base(ctx, network, endpoint)
		}
		peerMGR.mu.Lock()
		peerMGR.connects++
		peerMGR.mu.Unlock()
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Role: uint8(ceph.EntityTypeMgr), ID: id, Credential: credential, ServerFeatures: clienttest.Profile(manager).Supported, Service: peerMGR.handle})
		return client, nil
	}
	return options
}

func dialClient(t *testing.T, peerMGR *serviceMGR) (*control.Client, context.Context) {
	t.Helper()
	return dialWithOptions(t, serviceOptions(t, peerMGR))
}

func dialWithOptions(t *testing.T, options control.Options) (*control.Client, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	t.Cleanup(cancel)
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ctx
}

func TestMgrServiceOpenUpdateReportAndAcknowledgedClose(t *testing.T) {
	for _, pair := range [][2]byte{{17, 17}, {18, 18}, {19, 19}, {20, 20}, {21, 21}, {20, 17}} {
		t.Run(fmt.Sprintf("mon%d-mgr%d", pair[0], pair[1]), func(t *testing.T) { testServiceRegistration(t, pair[0], pair[1]) })
	}
}
func testServiceRegistration(t *testing.T, mon, manager byte) {
	peerMGR := &serviceMGR{ack: true}
	c, ctx := dialWithOptions(t, serviceCluster(t, peerMGR, mon, manager))
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true,
		Metadata: map[string]string{"zone": "a"}, Status: map[string]string{"state": "up"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := svc.PeerSupported(); got != clienttest.Profile(manager).Supported {
		t.Fatalf("service peer features %#x", got)
	}
	wantOpen, _ := mgr.MgrOpen("svc", "d1", map[string]string{"zone": "a"}, map[string]string{"state": "up"})
	opens := peerMGR.messages(ceph.MgrOpenMessage)
	if len(opens) != 1 || !bytes.Equal(opens[0].Front, wantOpen.Front) || opens[0].Version != 3 {
		t.Fatalf("open = %+v", opens)
	}
	if cfg := svc.Configure(); cfg.StatsPeriod != 0 || cfg.StatsThreshold != 3 || cfg.Extension != nil {
		t.Fatalf("configure = %+v", cfg)
	}
	if err := svc.UpdateMetadata(ctx, map[string]string{"key": strings.Repeat("x", mgr.MaxServiceStringBytes+1)}); !errors.Is(err, mgr.ErrServiceRegistration) {
		t.Fatal("invalid metadata", err)
	}
	oversized := map[string]string{"key": strings.Repeat("x", mgr.MaxServiceStringBytes+1)}
	for _, report := range []Report{{Status: oversized}, {TaskStatus: oversized}} {
		if err := svc.Report(ctx, report); !errors.Is(err, mgr.ErrServiceRegistration) {
			t.Fatal("invalid service report", err)
		}
	}
	if err := svc.UpdateMetadata(ctx, map[string]string{"zone": "b"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Report(ctx, Report{Status: map[string]string{"state": "busy"}, TaskStatus: map[string]string{"task": "x"}}); err != nil {
		t.Fatal(err)
	}
	wantUpdate, _ := mgr.MgrUpdate("svc", "d1", map[string]string{"zone": "b"})
	wantReport, _ := mgr.MgrReport("svc", "d1", map[string]string{"state": "busy"}, map[string]string{"task": "x"})
	clienttest.WaitFor(t, ctx, "update and report", func() bool {
		return len(peerMGR.messages(ceph.MgrUpdateMessage)) == 1 && len(peerMGR.messages(ceph.MgrReportMessage)) == 1
	})
	if !bytes.Equal(peerMGR.messages(ceph.MgrUpdateMessage)[0].Front, wantUpdate.Front) || !bytes.Equal(peerMGR.messages(ceph.MgrReportMessage)[0].Front, wantReport.Front) {
		t.Fatal("update or report bytes differ")
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if len(peerMGR.messages(ceph.MgrCloseMessage)) != 1 || svc.Err() != nil {
		t.Fatal("close was not sent once or recorded an error")
	}
	select {
	case <-svc.Done():
	default:
		t.Fatal("Done is open after Close")
	}
	if err := svc.Report(ctx, Report{}); !errors.Is(err, ErrServiceClosed) {
		t.Fatal("report after close:", err)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatal("Close is not idempotent:", err)
	}
	// The identity is free again for an explicit new registration.
	again, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal("re-registration after close:", err)
	}
	_ = again.Close(ctx)
}

func TestMgrServiceRequiresOptInAndValidIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, mockOptions(t, 20, [16]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if _, err := Open(ctx, c, Options{Service: "svc", Daemon: "d"}); !errors.Is(err, ErrDisabled) {
		t.Fatal("opt-in not required:", err)
	}
	peerMGR := &serviceMGR{}
	enabled, ctx2 := dialClient(t, peerMGR)
	for _, bad := range []Options{{Daemon: "d"}, {Service: "s"}, {Service: "s\x00", Daemon: "d"}} {
		if _, err := Open(ctx2, enabled, bad); !errors.Is(err, mgr.ErrServiceRegistration) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
	if peerMGR.connections() != 0 {
		t.Fatal("a refused registration dialed the MGR")
	}
}

func TestMgrServiceUnavailableWaitIsKnownBeforeSendAndReleasesReservation(t *testing.T) {
	for _, ending := range []string{"deadline", "cancel", "client-close"} {
		t.Run(ending, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				peerMGR := &serviceMGR{ack: true}
				c, ctx := dialClient(t, peerMGR)
				if _, err := c.WaitMgrMap(ctx, 0); err != nil {
					t.Fatal(err)
				}
				client.Of(c).Mu.Lock()
				original := client.Of(c).MgrMap
				client.Of(c).MgrMap.Available = false
				client.Of(c).Signal()
				client.Of(c).Mu.Unlock()
				call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
				result := make(chan error, 1)
				go func() {
					svc, err := Open(call, c, Options{Service: "svc", Daemon: "waiting"})
					if svc != nil {
						result <- errors.New("unavailable wait returned a handle")
						return
					}
					result <- err
				}()
				clienttest.WaitFor(t, ctx, "reserved unavailable wait", func() bool {
					client.Of(c).Mu.Lock()
					defer client.Of(c).Mu.Unlock()
					return registry(client.Of(c)).services.Get(serviceKey{"svc", "waiting"}) != nil && len(client.Of(c).MgrGate) == 1
				})
				want := context.DeadlineExceeded
				switch ending {
				case "cancel":
					want = context.Canceled
					cancel()
				case "client-close":
					want = messenger.ErrClosed
					if err := c.Close(); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case err := <-result:
					if !errors.Is(err, want) || errors.As(err, new(*messenger.OutcomeUnknownError)) {
						t.Fatal("unavailable wait classification", err)
					}
				case <-ctx.Done():
					t.Fatal("unavailable wait did not return")
				}
				client.Of(c).Mu.Lock()
				held, gate := registry(client.Of(c)).services.Len(), len(client.Of(c).MgrGate)
				client.Of(c).MgrMap = original
				client.Of(c).Signal()
				client.Of(c).Mu.Unlock()
				peerMGR.mu.Lock()
				dials := peerMGR.connects
				peerMGR.mu.Unlock()
				if held != 0 || gate != 0 || dials != 0 || len(peerMGR.messages(ceph.MgrOpenMessage)) != 0 {
					t.Fatal("wait retained capacity or sent an open", held, gate, dials)
				}
				if ending != "client-close" {
					svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "waiting"})
					if err != nil {
						t.Fatal("explicit registration could not reuse reservation", err)
					}
					if err := svc.Close(ctx); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestMgrServiceDuplicateAndBoundAreRefusedBeforeSending(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, ctx := dialClient(t, peerMGR)
	first, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	opens := len(peerMGR.messages(ceph.MgrOpenMessage))
	if _, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1"}); !errors.Is(err, ErrExists) {
		t.Fatal("duplicate:", err)
	}
	if len(peerMGR.messages(ceph.MgrOpenMessage)) != opens {
		t.Fatal("a duplicate registration sent an open")
	}
	var open []*Service
	for i := 1; i < MaxServices; i++ {
		s, err := Open(ctx, c, Options{Service: "svc", Daemon: "n" + string(rune('a'+i)), DisableBeacon: true})
		if err != nil {
			t.Fatal(i, err)
		}
		open = append(open, s)
	}
	if _, err := Open(ctx, c, Options{Service: "svc", Daemon: "over", DisableBeacon: true}); !errors.Is(err, messenger.ErrLimitExceeded) || errors.Is(err, ErrExists) {
		t.Fatal("bound:", err)
	}
	_ = first.Close(ctx)
	for _, s := range open {
		_ = s.Close(ctx)
	}
}

func TestMgrServiceBeaconFollowsTheConfiguredPeriod(t *testing.T) {
	peerMGR := &serviceMGR{ack: true, period: 1}
	c, ctx := dialClient(t, peerMGR)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Close(ctx) }()
	if svc.Configure().StatsPeriod != time.Second {
		t.Fatal("period not recorded", svc.Configure())
	}
	clienttest.WaitFor(t, ctx, "a beacon", func() bool { return len(peerMGR.messages(ceph.MgrReportMessage)) >= 1 })
	want, _ := mgr.MgrReport("svc", "d1", nil, nil)
	if got := peerMGR.messages(ceph.MgrReportMessage)[0]; !bytes.Equal(got.Front, want.Front) {
		t.Fatal("beacon is not the empty report")
	}
}

func TestMgrServiceZeroPeriodAndDisabledBeaconSendNoReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, period := range []uint32{0, 1} {
			peerMGR := &serviceMGR{ack: true, period: period}
			c, ctx := dialClient(t, peerMGR)
			svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: period != 0})
			if err != nil {
				t.Fatal(err)
			}
			<-time.After(2 * time.Second)
			synctest.Wait()
			if n := len(peerMGR.messages(ceph.MgrReportMessage)); n != 0 {
				t.Fatalf("%d reports with period %d", n, period)
			}
			_ = svc.Close(ctx)
		}
	})
}

func TestMgrServiceUnconfirmedOpenAndCloseKeepUncertainty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		silent := &serviceMGR{silent: true}
		c, ctx := dialClient(t, silent)
		short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		if _, err := Open(short, c, Options{Service: "svc", Daemon: "d1"}); !errors.As(err, new(*messenger.OutcomeUnknownError)) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("silent MGR:", err)
		}
		if len(silent.messages(ceph.MgrOpenMessage)) != 1 {
			t.Fatal("the open was not sent exactly once")
		}
		// The failed handle released its identity, but nothing re-opens it implicitly.
		<-time.After(2 * time.Second)
		synctest.Wait()
		if len(silent.messages(ceph.MgrOpenMessage)) != 1 {
			t.Fatal("the library resent the open")
		}

		noAck := &serviceMGR{ack: false}
		c2, ctx2 := dialClient(t, noAck)
		svc, err := Open(ctx2, c2, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
		if err != nil {
			t.Fatal(err)
		}
		closeCtx, cancelClose := context.WithTimeout(ctx2, 200*time.Millisecond)
		defer cancelClose()
		if err := svc.Close(closeCtx); !errors.Is(err, ErrCloseUnconfirmed) {
			t.Fatal("unacknowledged close:", err)
		}
		select {
		case <-svc.Done():
		default:
			t.Fatal("handle still open after an unconfirmed close")
		}
	})
}

func TestMgrServiceFailsWhenTheConnectionOrActiveManagerEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dropping := &serviceMGR{closeConn: true}
		c, ctx := dialClient(t, dropping)
		if _, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1"}); !errors.As(err, new(*messenger.OutcomeUnknownError)) {
			t.Fatal("dropped connection:", err)
		}

		peerMGR := &serviceMGR{ack: true}
		c2, ctx2 := dialClient(t, peerMGR)
		svc, err := Open(ctx2, c2, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
		if err != nil {
			t.Fatal(err)
		}
		// The MON publishes a new active MGR: the handle is bound to the old one.
		if _, err := c2.MonCommand(ctx2, ceph.Command{JSON: []byte(`{"prefix":"switch"}`)}); err != nil {
			t.Fatal(err)
		}
		clienttest.WaitFor(t, ctx2, "the handle to fail", func() bool {
			select {
			case <-svc.Done():
				return true
			default:
				return false
			}
		})
		if err := svc.Err(); !errors.Is(err, control.ErrManagerChanged) {
			t.Fatal("failure cause:", err)
		}
		if err := svc.Report(ctx2, Report{}); !errors.Is(err, ErrServiceClosed) || !errors.Is(err, control.ErrManagerChanged) {
			t.Fatal("report on a failed handle:", err)
		}
		if err := svc.Close(ctx2); !errors.Is(err, control.ErrManagerChanged) {
			t.Fatal("close on a failed handle:", err)
		}
		connects := peerMGR.connections()
		<-time.After(2 * time.Second)
		synctest.Wait()
		if peerMGR.connections() != connects || len(peerMGR.messages(ceph.MgrOpenMessage)) != 1 {
			t.Fatal("the library re-registered on its own after failover")
		}
	})
}

func TestMgrServiceDoesNotChangeOrdinaryManagerCommands(t *testing.T) {
	manager := &serviceMGR{ack: true}
	c, ctx := dialClient(t, manager)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Close(ctx) }()
	got, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	if err != nil || string(got.Data) != `{"ok":true}` {
		t.Fatal("ordinary MGR command beside a service session:", got, err)
	}
	if manager.connections() < 2 {
		t.Fatal("the registration did not use its own connection", manager.connections())
	}
}

func TestMgrServiceCloseOfTheClientEndsHandles(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, ctx := dialClient(t, peerMGR)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	select {
	case <-svc.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("handle survived Client.Close")
	}
	if !errors.Is(svc.Err(), messenger.ErrClosed) {
		t.Fatal("terminal cause", svc.Err())
	}
	if _, err := Open(ctx, c, Options{Service: "svc", Daemon: "d2"}); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("registration on a closed client")
	}
}

func TestMgrServiceConcurrentCloseHonorsEachContextAndSharesTheResult(t *testing.T) {
	synctest.Test(t, testConcurrentCloseHonorsEachContextAndSharesTheResult)
}
func testConcurrentCloseHonorsEachContextAndSharesTheResult(t *testing.T) {
	peerMGR := &serviceMGR{ack: false}
	c, ctx := dialClient(t, peerMGR)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	firstCtx, cancelFirst := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancelFirst()
	first := make(chan error, 1)
	go func() { first <- svc.Close(firstCtx) }()
	clienttest.WaitFor(t, ctx, "the first Close to send MMgrClose", func() bool { return len(peerMGR.messages(ceph.MgrCloseMessage)) == 1 })

	// A second caller with a short deadline must return on its own deadline,
	// as unconfirmed, while the first caller is still waiting.
	secondCtx, cancelSecond := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancelSecond()
	began := time.Now()
	err = svc.Close(secondCtx)
	if elapsed := time.Since(began); elapsed > 300*time.Millisecond {
		t.Fatalf("second Close ignored its deadline for %v", elapsed)
	}
	if !errors.Is(err, ErrCloseUnconfirmed) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("second Close:", err)
	}
	select {
	case err := <-first:
		t.Fatal("the first Close ended early:", err)
	default:
	}

	// The first call's terminal result is unconfirmed, and later and
	// concurrent callers receive that same result rather than success.
	if err := clienttest.Receive(t, first); !errors.Is(err, ErrCloseUnconfirmed) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("first Close:", err)
	}
	if err := svc.Close(ctx); !errors.Is(err, ErrCloseUnconfirmed) {
		t.Fatal("a later Close turned an unconfirmed close into success:", err)
	}
	if n := len(peerMGR.messages(ceph.MgrCloseMessage)); n != 1 {
		t.Fatalf("%d MMgrClose messages were sent", n)
	}
}

func TestMgrServiceConcurrentCloseOfAnAcknowledgedCloseSucceedsForEveryCaller(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, ctx := dialClient(t, peerMGR)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 8)
	ready := make(chan struct{}, cap(results))
	start := make(chan struct{})
	for range cap(results) {
		go func() {
			ready <- struct{}{}
			select {
			case <-start:
				results <- svc.Close(ctx)
			case <-ctx.Done():
				results <- ctx.Err()
			}
		}()
	}
	for range cap(results) {
		clienttest.Receive(t, ready)
	}
	close(start)
	for i := 0; i < cap(results); i++ {
		if err := clienttest.Receive(t, results); err != nil {
			t.Fatal("concurrent Close:", err)
		}
	}
	if n := len(peerMGR.messages(ceph.MgrCloseMessage)); n != 1 {
		t.Fatalf("%d MMgrClose messages were sent", n)
	}
}

func mockOptions(t *testing.T, release byte, fsid [16]byte) control.Options {
	t.Helper()
	key, err := ceph.ParseKey(base64.StdEncoding.EncodeToString(clienttest.Credential()))
	if err != nil {
		t.Fatal(err)
	}
	return control.Options{Monitors: []string{"192.0.2.1:3300"}, Identity: "client.test", Key: key, ConnectTimeout: time.Second, DialContext: clienttest.Dialer(t, release, fsid)}
}

func (m *serviceMGR) connections() int { m.mu.Lock(); defer m.mu.Unlock(); return m.connects }

func TestMgrServiceReportIndependentUpdates(t *testing.T) {
	peer := &serviceMGR{ack: true}
	c, ctx := dialClient(t, peer)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	var want []message.Message
	for _, status := range []map[string]string{nil, {}, {"state": "busy"}} {
		for _, task := range []map[string]string{nil, {}, {"task": "running"}} {
			expected, err := mgr.MgrReport("svc", "d1", status, task)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, expected)
			if err := svc.Report(ctx, Report{Status: status, TaskStatus: task}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The acknowledged close follows every queued report on this connection.
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	got := peer.messages(ceph.MgrReportMessage)
	if len(got) != len(want) {
		t.Fatalf("received %d reports, want %d", len(got), len(want))
	}
	for i, m := range got {
		if m.Version != 9 || m.CompatVersion != 1 || !bytes.Equal(m.Front, want[i].Front) {
			t.Errorf("report %d: v%d/%d %x, want v9/1 %x", i, m.Version, m.CompatVersion, m.Front, want[i].Front)
		}
	}
}

func TestServiceOpenFailureReleasesRegistration(t *testing.T) {
	peer := &serviceMGR{ack: true}
	opts := serviceOptions(t, peer)
	opts.MaxFrameSize = 4096
	c, ctx := dialWithOptions(t, opts)
	input := Options{Service: "svc", Daemon: "large", DisableBeacon: true, Metadata: map[string]string{"note": strings.Repeat("x", 4096)}}
	if svc, err := Open(ctx, c, input); svc != nil || !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(svc, err)
	}
	input.Metadata = nil
	svc, err := Open(ctx, c, input)
	if err != nil {
		t.Fatal("retry after unsent open", err)
	}
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(peer.messages(ceph.MgrOpenMessage)); got != 1 {
		t.Fatal("opens received", got)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	core := client.Of(c)
	late := newService(core, input)
	if err := startServiceWorkers(core, late); !errors.Is(err, messenger.ErrClosed) || !errors.Is(late.Err(), messenger.ErrClosed) {
		t.Fatal(err, late.Err())
	}
}
