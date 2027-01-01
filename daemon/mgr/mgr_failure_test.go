package mgr

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestMGRListenerFailureCancelsHandshake(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{})
	l := f.listener
	daemontest.CheckListenerFailure(t, l.State().Bound.String(), f.bound, func() (int, error) {
		s := l.State()
		return s.Handshakes, s.Err
	})
}
