package mds

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestMDSListenerFailureCancelsHandshake(t *testing.T) {
	l := newMDSPair(t, nil).a.messenger
	daemontest.CheckListenerFailure(t, l.State().Bound.String(), l.options.Listener, func() (int, error) {
		s := l.State()
		return s.Handshakes, s.Err
	})
}
