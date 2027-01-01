package mds

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Keep the ordered transport queue full without starting its writer. This
// fixes the boundary after an MDS call is tracked but before SendControl
// admits it, without depending on network timing or a large allocation.
func mdsSubmitBlockedAtAdmission(t *testing.T) (*clientRef, *Session, context.CancelFunc, <-chan error) {
	t.Helper()
	c, s := mdsAdmissionSession(t)
	s.generation = 1
	fillControlQueue(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	result := make(chan error, 1)
	go func() {
		_, err := s.Submit(ctx, Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}})
		result <- err
	}()
	synctest.Wait()
	if len(s.requests) != 1 {
		t.Fatal("Submit did not reach its tracked, pre-admission boundary")
	}
	return c, s, cancel, result
}

func TestMDSSubmitLossBeforeAdmissionReleasesSlotOnce(t *testing.T) {
	synctest.Test(t, testMDSSubmitLossBeforeAdmissionReleasesSlotOnce)
}

func testMDSSubmitLossBeforeAdmissionReleasesSlotOnce(t *testing.T) {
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
		// Release the blocked second receive so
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
	synctest.Test(t, testMDSSubmitLossBeforeAdmissionCannotStealAnotherSlot)
}

func testMDSSubmitLossBeforeAdmissionCannotStealAnotherSlot(t *testing.T) {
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
	synctest.Test(t, testMDSSubmitCanceledBeforeAdmissionReturnsSlot)
}

func testMDSSubmitCanceledBeforeAdmissionReturnsSlot(t *testing.T) {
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
