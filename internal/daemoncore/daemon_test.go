package daemoncore

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestDaemonIgnoresFatalCauseOfReplacedSession checks that only the
// current MON session's cause can end the daemon.
func TestDaemonIgnoresFatalCauseOfReplacedSession(t *testing.T) {
	replaced, current := &messenger.Session{}, &messenger.Session{}
	d := &Daemon{changed: make(chan struct{}), wake: make(chan struct{}, 1), cancel: func() {}, sessions: map[*messenger.Session]struct{}{}, mon: current, monReady: true}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	d.sends = map[*daemonMonitorSend]struct{}{{session: current, cancel: cancel}: {}}
	d.pending = []daemonAuthRequest{{rotating: true}}
	d.sessionClosed(replaced, ceph.ErrRelease)
	if d.failure != nil || !d.monReady || len(d.pending) != 1 || ctx.Err() != nil {
		t.Fatal("a replaced session's cause changed the daemon", d.failure, d.monReady)
	}
	refusal := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -13}
	d.sessionClosed(current, refusal)
	if d.failure != nil || d.monReady || len(d.pending) != 0 || len(d.sends) != 0 || context.Cause(ctx) != refusal {
		t.Fatal("refused MON session must withdraw its sends and pending requests without ending the role", d.failure, context.Cause(ctx))
	}
	d.mon, d.monReady = &messenger.Session{}, true
	d.sessionClosed(d.mon, ceph.ErrRelease)
	if !errors.Is(d.failure, ceph.ErrRelease) || d.monReady {
		t.Fatal("the current session's cause was discarded", d.failure, d.monReady)
	}
}
