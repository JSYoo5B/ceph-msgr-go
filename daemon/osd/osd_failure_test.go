package osd

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestOSDListenerFailureCancelsHandshake(t *testing.T) {
	l := newPeerListenerFixture(t, nil).listener
	daemontest.CheckListenerFailure(t, l.State().Bound.String(), l.options.Listener, func() (int, error) {
		s := l.State()
		return s.Handshakes, s.Err
	})
}
