package mon

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestMONListenerFailureCancelsHandshake(t *testing.T) {
	l := newMonRoleFixture(t, 0, monTestKey(t, cephx.AES, 1), &fixedKeyServer{}, admitMonPeer).listener
	daemontest.CheckListenerFailure(t, l.State().Bound.String(), l.listener, func() (int, error) {
		s := l.State()
		return s.Handshakes, s.Err
	})
}
