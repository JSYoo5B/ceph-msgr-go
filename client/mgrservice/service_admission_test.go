package mgrservice

import (
	"bytes"
	"context"
	"errors"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The setup admission of dialService ends when the dial returns, and the
// handle's workers are admitted afterwards. These tests drive the two steps of
// Open separately, so Client.Close runs exactly between them without
// a sleep or a hook in the product.
func dialedMgrService(t *testing.T, mgr *serviceMGR, daemon string) (*control.Client, *Service) {
	t.Helper()
	c, ctx := dialClient(t, mgr)
	svc := newService(client.Of(c), Options{Service: "svc", Daemon: daemon, DisableBeacon: true})
	if err := reserveService(client.Of(c), svc); err != nil {
		t.Fatal(err)
	}
	if err := dialService(ctx, client.Of(c), svc); err != nil {
		t.Fatal(err)
	}
	if len(client.Of(c).MgrGate) != 0 {
		t.Fatal("a returned dial kept its setup admission")
	}
	return c, svc
}

func reservedMgrServices(c *control.Client) int {
	client.Of(c).Mu.Lock()
	defer client.Of(c).Mu.Unlock()
	return registry(client.Of(c)).services.Len()
}

//spec:unit MGR service registration
func TestMgrServiceWorkersAreNotAdmittedAfterClose(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, svc := dialedMgrService(t, peerMGR, "shutdown-wins")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	open, err := mgr.MgrOpen(svc.options.Service, svc.options.Daemon, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := svc.register(t.Context(), open)
	if handle != nil || !errors.Is(err, messenger.ErrClosed) || errors.As(err, new(*messenger.OutcomeUnknownError)) {
		t.Fatal("workers were admitted after Close returned, or the refusal is not a known local close:", err)
	}
	select {
	case <-svc.Done():
	default:
		t.Fatal("the refused handle is not terminal")
	}
	if got := svc.Err(); !errors.Is(got, messenger.ErrClosed) {
		t.Fatal("terminal cause of the refused handle:", got)
	}
	if n := reservedMgrServices(c); n != 0 {
		t.Fatal("the refused open kept its reserved identity:", n)
	}
	if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 0 {
		t.Fatal("a registration reached the MGR:", len(opens))
	}
}

//spec:unit MGR service registration
func TestMgrServiceWorkersAdmittedBeforeCloseEndWithIt(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, svc := dialedMgrService(t, peerMGR, "admission-wins")
	if err := startServiceWorkers(client.Of(c), svc); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Close returned, so the client's worker group is empty: a second wait
	// must not block on a worker that was admitted above.
	client.Of(c).WG.Wait()
	select {
	case <-svc.Done():
	default:
		t.Fatal("Close returned before the admitted handle ended")
	}
	if got := svc.Err(); !errors.Is(got, messenger.ErrClosed) {
		t.Fatal("terminal cause of the handle:", got)
	}
	if n := reservedMgrServices(c); n != 0 {
		t.Fatal("the closed client kept a reserved identity:", n)
	}
	if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 0 {
		t.Fatal("a registration reached the MGR:", len(opens))
	}
}

func TestServiceOpenCanceledAfterDial(t *testing.T) {
	peer := &serviceMGR{ack: true}
	c, svc := dialedMgrService(t, peer, "cancel")
	open, err := mgr.MgrOpen(svc.options.Service, svc.options.Daemon, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	handle, err := svc.register(ctx, open)
	var unknown *messenger.OutcomeUnknownError
	if handle != nil || !errors.Is(err, context.Canceled) || errors.As(err, &unknown) || !errors.Is(svc.Err(), context.Canceled) {
		t.Fatal("unsent registration", err, svc.Err())
	}
	if reservedMgrServices(c) != 0 {
		t.Fatal("registration retained after canceled enqueue")
	}
	// Reuse the same name and wait for the peer to acknowledge the close.
	retryCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	retry, err := Open(retryCtx, c, svc.options)
	if err != nil {
		t.Fatal(err)
	}
	if err := retry.Close(retryCtx); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if opens := len(peer.messages(ceph.MgrOpenMessage)); opens != 1 {
		t.Fatal("opens", opens)
	}
}

func TestBeaconQueueFailureEndsService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := &client.Core{Ctx: t.Context()}
		svc := newService(core, Options{Service: "svc", Daemon: "beacon"})
		if err := reserveService(core, svc); err != nil {
			t.Fatal(err)
		}
		// Isolate the beacon's send error from the transport close callback.
		local, remote := net.Pipe()
		defer func() { _ = remote.Close() }()
		svc.s = messenger.New(&messenger.Transport{Conn: local}, messenger.Config{})
		cause := errors.New("writer stopped")
		svc.s.Fail(cause)
		if err := svc.onMessage(serviceConfigure(1, 3)); err != nil {
			t.Fatal(err)
		}
		core.WG.Add(1)
		go svc.beaconLoop()
		select {
		case <-svc.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("beacon send failure left the service running")
		}
		core.WG.Wait()
		if !errors.Is(svc.Err(), cause) || registry(core).services.Len() != 0 {
			t.Fatal("beacon failure", svc.Err())
		}
	})
}

// Hold the registry lock so failure cannot release the key. A mutex wait
// is not a durable block for synctest. Observe the releaser on the stack
// before checking Done, independently of the scheduling of the waiter.
func TestServiceFailureReleasesKeyBeforeDone(t *testing.T) {
	core := &client.Core{}
	options := Options{Service: "svc", Daemon: "retry"}
	svc := newService(core, options)
	if err := reserveService(core, svc); err != nil {
		t.Fatal(err)
	}
	retry := newService(core, options)
	if err := reserveService(core, retry); !errors.Is(err, ErrExists) {
		t.Fatal("live duplicate", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	waiter := clienttest.Go(func() (*Service, error) { return svc.waitOpen(ctx) })
	core.Mu.Lock()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		svc.fail(messenger.ErrLimitExceeded)
	}()
	func() {
		defer core.Mu.Unlock()
		buf := make([]byte, 64<<10)
		for {
			n := runtime.Stack(buf, true)
			if bytes.Contains(buf[:n], []byte("/mgrservice.releaseService(")) {
				break
			}
			if n == len(buf) {
				buf = make([]byte, 2*len(buf))
			}
			if ctx.Err() != nil {
				t.Fatal("failure did not reach registry release")
			}
			runtime.Gosched()
		}
		select {
		case <-svc.Done():
			t.Error("failure published while the registration was still held")
		default:
		}
	}()
	got := clienttest.Receive(t, waiter)
	if got.Value != nil || !errors.As(got.Err, new(*messenger.OutcomeUnknownError)) || !errors.Is(got.Err, messenger.ErrLimitExceeded) {
		t.Fatal("open outcome", got)
	}
	if err := reserveService(core, retry); err != nil {
		t.Fatal("immediate retry", err)
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("failure blocked", ctx.Err())
	}
	svc.finish(messenger.ErrClosed)
	if err := reserveService(core, newService(core, options)); !errors.Is(err, ErrExists) {
		t.Fatal("late finish released the replacement", err)
	}
	retry.finish(messenger.ErrClosed)
}

// Cancellation can wake waitOpen after fail publishes its error under mu
// but before finish has removed the registration.
func TestCanceledOpenJoinsRecordedFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		core := &client.Core{}
		opts := Options{Service: "svc", Daemon: "cancel"}
		svc := newService(core, opts)
		if err := reserveService(core, svc); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		waiter := clienttest.Go(func() (*Service, error) { return svc.waitOpen(ctx) })
		synctest.Wait()
		svc.mu.Lock()
		svc.err = messenger.ErrLimitExceeded
		svc.mu.Unlock()
		cancel()
		synctest.Wait()
		select {
		case got := <-waiter:
			t.Fatal("returned before registry release", got)
		default:
		}
		svc.finish(messenger.ErrLimitExceeded)
		got := clienttest.Receive(t, waiter)
		var unknown *messenger.OutcomeUnknownError
		if got.Value != nil || !errors.As(got.Err, &unknown) || !errors.Is(got.Err, messenger.ErrLimitExceeded) {
			t.Fatal("cancellation lost the recorded failure", got)
		}
		retry := newService(core, opts)
		if err := reserveService(core, retry); err != nil {
			t.Fatal("retry after cancellation", err)
		}
		retry.finish(messenger.ErrClosed)
	})
}
