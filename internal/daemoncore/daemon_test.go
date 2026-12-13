package daemoncore

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TestMgrDaemonIgnoresFatalCauseOfReplacedSession checks that only the
// current MON session's cause can end the daemon.
func TestMgrDaemonIgnoresFatalCauseOfReplacedSession(t *testing.T) {
	replaced, current := &messenger.Session{}, &messenger.Session{}
	d := &Daemon{changed: make(chan struct{}), wake: make(chan struct{}, 1), cancel: func() {}, sessions: map[*messenger.Session]struct{}{}, mon: current, monReady: true}
	d.sessionClosed(replaced, maps.ErrRelease)
	if d.failure != nil || !d.monReady {
		t.Fatal("a replaced session's cause changed the daemon", d.failure, d.monReady)
	}
	d.sessionClosed(current, maps.ErrRelease)
	if !errors.Is(d.failure, maps.ErrRelease) || d.monReady {
		t.Fatal("the current session's cause was discarded", d.failure, d.monReady)
	}
}
