package mds

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Done is evaluated only after the caller reaches its admission select. A
// full slot/queue fixes that boundary without scheduler sleeps.
type mdsAdmissionObservedContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *mdsAdmissionObservedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func mdsAdmissionObserve(ctx context.Context) *mdsAdmissionObservedContext {
	return &mdsAdmissionObservedContext{Context: ctx, entered: make(chan struct{})}
}

func mdsAdmissionAwait(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("admission boundary was not reached")
	}
}

func mdsAdmissionSession(t *testing.T) (*clientRef, *Session) {
	t.Helper()
	local, remote := net.Pipe()
	transport := messenger.New(&messenger.Transport{Conn: local}, messenger.Config{})
	t.Cleanup(func() { transport.Fail(messenger.ErrClosed); _ = remote.Close(); transport.Wait() })
	c := &clientRef{options: &control.Options{EnableCephFS: true, MaxFrameSize: 1 << 20}, core: &client.Core{Ctx: context.Background(), Calls: make(chan struct{}, 1)}}
	m := &Connection{client: c, session: transport}
	s := &Session{conn: m, state: SessionOpen, changed: make(chan struct{}), done: make(chan struct{}),
		open: SessionOpenInfo{SupportedFeatures: CephFSClientFeatures()}}
	m.cephfs = s
	return c, s
}

func TestMDSSubmitSlotWaitCannotEnterClosingSession(t *testing.T) {
	c, s := mdsAdmissionSession(t)
	c.core.Calls <- struct{}{} // A holds the only shared slot.
	base, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ctx := mdsAdmissionObserve(base)
	type result struct {
		call *RequestCall
		err  error
	}
	resultCh := make(chan result, 1)
	go func() {
		call, err := s.Submit(ctx, Request{Op: cephmds.OpSetFileLock})
		resultCh <- result{call, err}
	}()
	mdsAdmissionAwait(t, ctx.entered)
	closeCtx, stop := context.WithCancel(base)
	defer stop()
	closing := make(chan error, 1)
	go func() { closing <- s.Close(closeCtx) }()
	clienttest.WaitFor(t, base, "REQUEST_CLOSE admission", func() bool { return s.Status().State == SessionClosing })
	stop()
	select {
	case err := <-closing:
		if !errors.Is(err, context.Canceled) || s.Status().State != SessionClosing {
			t.Fatal("Close did not establish the closing boundary", err, s.Status())
		}
	case <-base.Done():
		t.Fatal(base.Err())
	}
	<-c.core.Calls // A completes after CLOSE admission.
	select {
	case got := <-resultCh:
		if got.call != nil || got.err == nil {
			t.Error("slot waiter admitted a new request after REQUEST_CLOSE", got.err)
		}
		// Release any wrongly admitted call.
		s.mu.Lock()
		if got.call != nil {
			s.resolveLocked(got.call, ErrSessionClosed)
		}
		tracked := len(s.requests)
		s.mu.Unlock()
		if tracked != 0 || len(c.core.Calls) != 0 {
			t.Error("closing refusal leaked tracking or slots", tracked, len(c.core.Calls))
		}
	case <-base.Done():
		t.Fatal("slot waiter failed to resolve", base.Err())
	}
}

func TestMDSCloseCannotOvertakeTrackedRequestAdmission(t *testing.T) {
	synctest.Test(t, testMDSCloseCannotOvertakeTrackedRequestAdmission)
}

func testMDSCloseCannotOvertakeTrackedRequestAdmission(t *testing.T) {
	c, s, cancelSubmit, submitResult := mdsSubmitBlockedAtAdmission(t)
	base, cancelClose := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelClose()
	ctx := mdsAdmissionObserve(base)
	closeResult := make(chan error, 1)
	go func() { closeResult <- s.Close(ctx) }()
	mdsAdmissionAwait(t, ctx.entered)
	s.mu.Lock()
	selected, state := s.closeSent, s.state
	s.mu.Unlock()
	if selected || state != SessionOpen {
		t.Error("Close selected REQUEST_CLOSE while an earlier tracked request still awaited queue admission", selected, state)
	}
	cancelClose()
	select {
	case err := <-closeResult:
		if !errors.Is(err, context.Canceled) {
			t.Error("Close gate wait ignored its context", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not leave its admission gate on cancellation")
	}
	cancelSubmit()
	select {
	case err := <-submitResult:
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, context.Canceled) || errors.As(err, &unknown) {
			t.Error("known-unsent request cancellation changed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("tracked request did not leave queue admission on cancellation")
	}
	s.mu.Lock()
	tracked, selected, state := len(s.requests), s.closeSent, s.state
	s.mu.Unlock()
	if tracked != 0 || len(c.core.Calls) != 0 || selected || state != SessionOpen {
		t.Fatal("canceled admission left a slot, close selection or session transition", tracked, len(c.core.Calls), selected, state)
	}
}

func TestMDSCloseFailedQueueAdmissionAllowsNewRequest(t *testing.T) {
	synctest.Test(t, testMDSCloseFailedQueueAdmissionAllowsNewRequest)
}

func testMDSCloseFailedQueueAdmissionAllowsNewRequest(t *testing.T) {
	c, s := mdsAdmissionSession(t)
	fillControlQueue(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := s.Close(ctx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("full queue did not refuse Close", err)
	}
	base, stop := context.WithTimeout(context.Background(), 3*time.Second)
	result := make(chan error, 1)
	go func() { _, err := s.Submit(base, Request{Op: cephmds.OpGetattr}); result <- err }()
	synctest.Wait()
	if len(s.requests) != 1 || s.closeSent || s.state != SessionOpen {
		stop()
		t.Fatal("Close admission failure poisoned new Submit", len(s.requests), s.closeSent, s.state)
	}
	stop()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("new Submit remained stuck")
	}
	if len(c.core.Calls) != 0 {
		t.Fatal("new Submit leaked its slot")
	}
}

func TestMDSCloseGateWaitDoesNotBlockSessionLoss(t *testing.T) {
	synctest.Test(t, testMDSCloseGateWaitDoesNotBlockSessionLoss)
}

func testMDSCloseGateWaitDoesNotBlockSessionLoss(t *testing.T) {
	c, s, cancelSubmit, submitResult := mdsSubmitBlockedAtAdmission(t)
	s.mu.Lock()
	tracked := s.requests[1]
	s.mu.Unlock()
	base, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	ctx := mdsAdmissionObserve(base)
	closeResult := make(chan error, 1)
	go func() { closeResult <- s.Close(ctx) }()
	mdsAdmissionAwait(t, ctx.entered)
	loss := errors.New("session lost while request admission holds the Close gate")
	resolved := make(chan struct{})
	go func() { s.lost(loss); close(resolved) }()
	mdsAdmissionAwait(t, resolved)
	select {
	case err := <-closeResult:
		if !errors.Is(err, loss) || !errors.Is(err, ErrSessionActive) {
			t.Error("Close lost the terminal cause while waiting for admission", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close gate wait did not wake on session loss")
	}
	if len(c.core.Calls) != 0 {
		t.Error("terminal resolver did not release the tracked slot")
	}
	cancelSubmit()
	select {
	case err := <-submitResult:
		if !errors.Is(err, context.Canceled) {
			t.Error("known-unsent admission failure changed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("request admission did not resolve after cancellation")
	}
	s.mu.Lock()
	cause, remaining := tracked.err, len(s.requests)
	s.mu.Unlock()
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(cause, &unknown) || !errors.Is(cause, loss) || remaining != 0 || len(c.core.Calls) != 0 {
		t.Fatal("admission cleanup changed the first unknown cause or slot ownership", cause, remaining, len(c.core.Calls))
	}
}

func TestMDSAdmissionConfirmedClosePreservesOtherOwners(t *testing.T) {
	for _, kind := range []string{"slot", "gate"} {
		t.Run(kind, func(t *testing.T) {
			c, s := mdsAdmissionSession(t)
			s.requestAdmission = make(chan struct{}, 1)
			s.requestAdmission <- struct{}{} // A different admission owner.
			c.core.Calls <- struct{}{}       // A different shared-slot owner.
			base, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			ctx := mdsAdmissionObserve(base)
			result := make(chan error, 1)
			go func() {
				if kind == "slot" {
					result <- s.acquireSlot(ctx)
				} else {
					result <- s.lockRequestAdmission(ctx)
				}
			}()
			mdsAdmissionAwait(t, ctx.entered)
			// Exercise the actual CLOSE handler rather than inventing terminal
			// state: it stores ErrSessionClosed and wakes admission waiters.
			if err := s.dispatch(cephmds.ClientSession{Op: cephmds.SessionClose}, time.Now()); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if !errors.Is(err, ErrSessionClosed) {
					t.Error("confirmed CLOSE became successful admission", err)
				}
			case <-base.Done():
				t.Fatal("confirmed CLOSE did not wake admission", base.Err())
			}
			if len(c.core.Calls) != 1 || len(s.requestAdmission) != 1 || len(s.requests) != 0 {
				t.Fatal("terminal refusal changed another owner's gate/slot or tracking", len(c.core.Calls), len(s.requestAdmission), len(s.requests))
			}
		})
	}
}

// The unstarted writer cannot drain the bounded control queue.
func fillControlQueue(t *testing.T, s *Session) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	for range 64 {
		if err := s.conn.session.SendControl(ctx, message.Message{Type: ceph.ClientSessionMessage}); err != nil {
			t.Fatal("fill control queue", err)
		}
	}
}
