package mds

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Keep the ordered transport queue full without starting its writer. This
// fixes the boundary after an MDS call is tracked but before SendControl
// admits it, without depending on network timing or a large allocation.
func mdsSubmitBlockedAtAdmission(t *testing.T) (*clientRef, *Session, context.CancelFunc, <-chan error) {
	t.Helper()
	local, remote := net.Pipe()
	transport := messenger.New(&messenger.Transport{Conn: local}, messenger.Config{}, nil, nil)
	t.Cleanup(func() { transport.Fail(messenger.ErrClosed); _ = remote.Close(); transport.Wait() })
	for range 64 { // internal/messenger.New's bounded ordered writer queue.
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		err := transport.SendControl(ctx, message.Message{Type: ceph.ClientSessionMessage})
		stop()
		if err != nil {
			t.Fatal("could not fill the deterministic admission queue", err)
		}
	}
	c := &clientRef{options: &control.Options{EnableCephFS: true, MaxFrameSize: 1 << 20}, core: &client.Core{Ctx: context.Background(), Calls: make(chan struct{}, 1)}}
	m := &Connection{client: c, session: transport}
	s := &Session{conn: m, state: SessionOpen, generation: 1, changed: make(chan struct{}), done: make(chan struct{}),
		open: SessionOpenInfo{SupportedFeatures: CephFSClientFeatures()}}
	m.cephfs = s
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	result := make(chan error, 1)
	go func() {
		_, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
		result <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		tracked := len(s.requests)
		s.mu.Unlock()
		if tracked == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Submit did not reach its tracked, pre-admission boundary")
		}
		time.Sleep(time.Millisecond)
	}
	return c, s, cancel, result
}

func TestMDSSubmitLossBeforeAdmissionReleasesSlotOnce(t *testing.T) {
	c, s, cancel, result := mdsSubmitBlockedAtAdmission(t)
	s.mu.Lock()
	tracked := s.requests[1]
	s.mu.Unlock()
	// Session termination resolves the tracked call and returns its one slot
	// before the blocked SendControl returns a local cancellation error.
	loss := errors.New("synthetic session loss before request admission")
	s.lost(loss)
	if len(c.core.Calls) != 0 {
		t.Fatal("Lost did not return the tracked request slot")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || len(c.core.Calls) != 0 {
			t.Fatal("Submit admitted a canceled request or retained a slot", err, len(c.core.Calls))
		}
		s.mu.Lock()
		cause := tracked.err
		s.mu.Unlock()
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(cause, &unknown) || !errors.Is(cause, loss) {
			t.Fatal("admission cleanup overwrote the first session-loss outcome", cause)
		}
	case <-time.After(time.Second):
		// Bound the pre-fix failure and release the blocked second receive so
		// the regression leaves no goroutine behind. A correct implementation
		// reaches the result case without this cleanup-only token.
		c.core.Calls <- struct{}{}
		select {
		case err := <-result:
			if err != nil {
				t.Logf("worker exited with %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Submit remained stuck after the bounded regression cleanup")
		}
		t.Fatal("Submit tried to return an already-released in-flight slot and blocked after cancellation")
	}
}

func TestMDSSubmitLossBeforeAdmissionCannotStealAnotherSlot(t *testing.T) {
	c, s, cancel, result := mdsSubmitBlockedAtAdmission(t)
	s.lost(errors.New("synthetic session loss before request admission"))
	// Another session of this same Client may acquire the freed shared slot
	// before the old Submit's admission wait returns. Its token is not owned
	// by this call, even though both slots use the same client-wide channel.
	c.core.Calls <- struct{}{}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("Submit admitted a canceled request")
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not return its admission cancellation")
	}
	if len(c.core.Calls) != 1 {
		t.Fatal("failed Submit consumed another session's in-flight slot")
	}
	<-c.core.Calls
}

func TestMDSSubmitCanceledBeforeAdmissionReturnsSlot(t *testing.T) {
	c, s, cancel, result := mdsSubmitBlockedAtAdmission(t)
	cancel()
	select {
	case err := <-result:
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, context.Canceled) || errors.As(err, &unknown) {
			t.Fatal("known-unsent cancellation became an unknown execution outcome", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Submit did not return its known-unsent cancellation")
	}
	s.mu.Lock()
	tracked, state := len(s.requests), s.state
	s.mu.Unlock()
	if tracked != 0 || len(c.core.Calls) != 0 || state != SessionOpen {
		t.Fatal("ordinary admission cancellation leaked tracking/slots or ended the session", tracked, len(c.core.Calls), state)
	}
}
