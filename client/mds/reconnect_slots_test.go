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
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func reconnectSlotFixture(t *testing.T, count, queued int) (*clientRef, *Connection, *Session, ReconnectState) {
	t.Helper()
	local, remote := net.Pipe()
	transport := messenger.New(&messenger.Transport{Conn: local}, messenger.Config{})
	t.Cleanup(func() { transport.Fail(messenger.ErrClosed); _ = remote.Close(); transport.Wait() })
	for range queued {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := transport.SendControl(ctx, message.Message{Type: ceph.ClientSessionMessage})
		cancel()
		if err != nil {
			t.Fatal("could not stage the bounded writer queue", err)
		}
	}
	c := &clientRef{options: &control.Options{EnableCephFS: true, MaxFrameSize: 4096}, core: &client.Core{Ctx: context.Background(), Auth: &cephx.Client{GlobalID: 20}, Calls: make(chan struct{}, 4)}}
	old := &Connection{client: c, globalID: 20, target: Target{FilesystemID: 7, Rank: 0}, address: ceph.Address{Nonce: 1}}
	lost := &Session{conn: old, state: SessionLost, generation: 1, open: SessionOpenInfo{SupportedFeatures: allMDSCephFSFeatures}}
	m := &Connection{client: c, globalID: 20, target: old.target, address: ceph.Address{Nonce: 2}, ctx: context.Background(), session: transport}
	var state ReconnectState
	for i := range count {
		state.Resubmit = append(state.Resubmit, &RequestCall{session: lost, transaction: uint64(7 + i), op: cephmds.OpGetattr, resolved: true,
			err: &messenger.OutcomeUnknownError{Cause: errors.New("old session lost")}, request: Request{Op: cephmds.OpGetattr, Path: cephmds.FilePath{Ino: 1}}})
	}
	return c, m, lost, state
}

func TestCephFSReconnectPrePrepareRefusalReturnsSlots(t *testing.T) {
	transportFailure := errors.New("new transport already failed")
	for _, test := range []struct {
		name string
		edit func(*clientRef, *Connection)
		want error
	}{
		{"existing-session", func(_ *clientRef, m *Connection) { m.cephfs = &Session{} }, ErrSessionExists},
		{"closed-connection", func(_ *clientRef, m *Connection) { m.closed = true }, messenger.ErrClosed},
		{"changed-identity", func(c *clientRef, _ *Connection) { c.core.Auth = &cephx.Client{GlobalID: 21} }, ErrIdentityChanged},
		{"failed-transport", func(_ *clientRef, m *Connection) { m.session.Fail(transportFailure) }, transportFailure},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, m, lost, state := reconnectSlotFixture(t, 2, 0)
			test.edit(c, m)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			s, calls, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
			var unknown *messenger.OutcomeUnknownError
			if s != nil || calls != nil || !errors.Is(err, test.want) || errors.As(err, &unknown) {
				t.Fatal("pre-prepare refusal changed its known outcome", s, calls, err)
			}
			if n := len(c.core.Calls); n != 0 {
				t.Errorf("pre-prepare refusal leaked %d reserved request slots", n)
				for range n { // Bound the pre-fix regression without leaked state.
					<-c.core.Calls
				}
			}
		})
	}
}

func TestCephFSReconnectCanceledReservationPreservesOtherSlots(t *testing.T) {
	c, m, lost, state := reconnectSlotFixture(t, 3, 0)
	// Two slots belong to independent work. This reconnect can acquire only
	// two of its three reservations before cancellation, and owns only those.
	c.core.Calls <- struct{}{}
	c.core.Calls <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, _, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
		result <- err
	}()
	deadline := time.Now().Add(time.Second)
	for len(c.core.Calls) != 4 {
		if time.Now().After(deadline) {
			t.Fatal("reconnect did not wait on its final slot reservation")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || len(c.core.Calls) != 2 || m.cephfs != nil {
			t.Fatal("partial reservation rollback consumed unrelated slots or opened a session", err, len(c.core.Calls), m.cephfs)
		}
	case <-time.After(time.Second):
		t.Fatal("reconnect did not roll back its partial reservations")
	}
	<-c.core.Calls
	<-c.core.Calls
}

func TestCephFSReconnectPreparePrefixAndSuffixReleaseOnce(t *testing.T) {
	for _, loseFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancellation", true: "loss-before-cancellation"}[loseFirst], func(t *testing.T) {
			// One remaining queue slot admits the first resend. The second
			// resend is tracked but cannot enter the writer; the third remains
			// an acquired, unregistered suffix reservation.
			c, m, lost, state := reconnectSlotFixture(t, 3, 63)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, _, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
				result <- err
			}()
			var opening *Session
			deadline := time.Now().Add(time.Second)
			for {
				c.core.Mu.Lock()
				opening = m.cephfs
				c.core.Mu.Unlock()
				if opening != nil {
					opening.mu.Lock()
					tracked, admitted := len(opening.requests), opening.queued
					opening.mu.Unlock()
					if tracked == 2 && admitted {
						break
					}
				}
				if time.Now().After(deadline) {
					t.Fatal("reconnect did not reach its admitted-prefix/tracked-request/unregistered-suffix boundary")
				}
				time.Sleep(time.Millisecond)
			}
			if loseFirst {
				opening.lost(errors.New("new session lost after its first resend was admitted"))
			}
			cancel()
			select {
			case err := <-result:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(err, &unknown) || !errors.Is(err, context.Canceled) || len(c.core.Calls) != 0 {
					t.Fatal("partial admission lost uncertainty or released reservations incorrectly", err, len(c.core.Calls))
				}
			case <-time.After(time.Second):
				// Release only the stuck regression's extra receives, then join
				// it so a failure cannot leave an unbounded worker behind.
				for range 4 {
					select {
					case c.core.Calls <- struct{}{}:
					default:
					}
				}
				select {
				case err := <-result:
					if err != nil {
						t.Logf("worker exited with %v", err)
					}
				case <-time.After(time.Second):
					t.Fatal("reconnect remained stuck after bounded regression cleanup")
				}
				t.Fatal("partial reconnect tried to return a reservation more than once")
			}
		})
	}
}

// Stop exactly at the return from submit, before the reconnect caller can
// update any state or admit the next frame.
func TestReconnectLossImmediatelyAfterResubmit(t *testing.T) {
	c, m, _, state := reconnectSlotFixture(t, 1, 0)
	s := &Session{conn: m, state: SessionOpening, changed: make(chan struct{}), done: make(chan struct{})}
	m.cephfs = s
	c.core.Calls <- struct{}{}
	chosen := state.Resubmit[0]
	oldest := chosen.Transaction()
	call, err := s.submit(t.Context(), chosen.request, allMDSCephFSFeatures, submission{transaction: oldest, reconnect: true, oldest: oldest})
	if err != nil {
		t.Fatal(err)
	}
	m.mdsTransportEnded(messenger.ErrClosed)
	var unknown *messenger.OutcomeUnknownError
	if _, err := call.WaitSafe(t.Context()); !errors.As(err, &unknown) || !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("resend lost its uncertain outcome", err)
	}
	if !c.mdsConns().unresolved[m.address] || m.cephfs != nil || len(c.core.Calls) != 0 {
		t.Fatal("loss after resend failed to retire the session and fence the address")
	}
}

func TestReconnectExceedingCallLimit(t *testing.T) {
	c, m, lost, state := reconnectSlotFixture(t, 5, 0)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	s, calls, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
	if !errors.Is(err, messenger.ErrLimitExceeded) || s != nil || calls != nil || len(c.core.Calls) != 0 || m.cephfs != nil {
		t.Fatal("impossible reservation admitted work", err)
	}
}

func TestConcurrentReconnectReservations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, a, lostA, stateA := reconnectSlotFixture(t, 3, 0)
		_, b, lostB, stateB := reconnectSlotFixture(t, 3, 0)
		b.client, lostB.conn.client = c, c
		b.target.Rank, lostB.conn.target.Rank = 1, 1
		b.address.Nonce, lostB.conn.address.Nonce = 4, 3
		for _, r := range stateB.Resubmit {
			r.transaction += 3
		}
		// Saturate the shared client, then let both reconnects wait before
		// releasing capacity. Interleaved single-slot reservations would give
		// each rank two slots and leave both waiting for a third.
		for range cap(c.core.Calls) {
			c.core.Calls <- struct{}{}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan error, 2)
		start := func(m *Connection, lost *Session, state ReconnectState) {
			_, _, err := m.ReconnectSession(ctx, lost, state, SessionOptions{RenewInterval: time.Hour})
			results <- err
		}
		go start(a, lostA, stateA)
		synctest.Wait()
		go start(b, lostB, stateB)
		synctest.Wait()
		for range cap(c.core.Calls) {
			c.core.ReleaseCall()
			synctest.Wait()
		}
		for _, m := range []*Connection{a, b} {
			s := m.cephfs
			if s == nil || len(s.requests) != 3 || !s.queued {
				t.Fatal("reconnect did not admit its three resends", m.target.Rank)
			}
			// A refusal resolves all three calls and releases the next rank.
			s.finish(SessionClosed, ErrSessionReconnectDenied)
			synctest.Wait()
			select {
			case err := <-results:
				if !errors.Is(err, ErrSessionReconnectDenied) {
					t.Fatal(err)
				}
			default:
				t.Fatal("reconnect did not return after refusal")
			}
		}
		if n := len(c.core.Calls); n != 0 {
			t.Fatal("leaked slots", n)
		}
	})
}
