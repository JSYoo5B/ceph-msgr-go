package mds

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"testing"
	"time"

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
			c.core.Mu.Lock()
			started, finished := make(chan struct{}), make(chan struct{})
			go func() {
				close(started)
				s.finish(state, cause)
				close(finished)
			}()
			<-started
			// Keep retirement blocked: publishing done here would let a caller
			// observe termination before the connection slot/address is retired.
			early := false
			select {
			case <-s.done:
				early = true
			case <-time.After(50 * time.Millisecond):
			}
			c.core.Mu.Unlock()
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
