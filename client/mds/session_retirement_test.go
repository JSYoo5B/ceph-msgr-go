package mds

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

func TestMDSSessionTerminalPublicationFollowsSlotRetirement(t *testing.T) {
	for _, state := range []SessionState{SessionRejected, SessionClosed, SessionLost} {
		t.Run(stateName(state), func(t *testing.T) {
			c := &clientRef{options: &control.Options{}, core: &client.Core{}}
			m := &Connection{client: c}
			s := &Session{conn: m, state: SessionOpening, queued: true, changed: make(chan struct{}), done: make(chan struct{})}
			m.cephfs = s
			cause := errors.New("terminal session")
			unresolved := state == SessionLost
			// Block finish at the session lock. With no other users of the
			// client lock, contention proves retirement has entered the critical
			// section that excludes admission of a replacement.
			s.mu.Lock()
			finished := make(chan struct{})
			go func() { s.finish(state, cause); close(finished) }()
			deadline := time.Now().Add(5 * time.Second)
			for c.core.Mu.TryLock() {
				c.core.Mu.Unlock()
				if time.Now().After(deadline) {
					s.mu.Unlock()
					t.Fatal("retirement did not acquire the client lock")
				}
				runtime.Gosched()
			}
			early := false
			select {
			case <-s.done:
				early = true
			default:
			}
			s.mu.Unlock()
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("session retirement did not finish")
			}
			if early {
				t.Fatal("terminal state was published before the connection slot/address was retired")
			}
			if m.cephfs != nil || c.mdsConns().unresolved[m.address] != unresolved {
				t.Fatal("incorrect retired connection slot or uncertain address")
			}
			if got := s.Status(); got.State != state || !errors.Is(got.Err, cause) {
				t.Fatal("terminal state or cause changed", got)
			}
		})
	}
}

func stateName(state SessionState) string {
	switch state {
	case SessionRejected:
		return "rejected"
	case SessionClosed:
		return "closed"
	default:
		return "lost"
	}
}
