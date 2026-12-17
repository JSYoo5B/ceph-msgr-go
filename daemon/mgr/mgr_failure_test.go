package mgr

import (
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
)

func TestMGRListenerFailureCancelsHandshake(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{})
	l := f.listener
	conn, err := net.Dial("tcp", l.State().Bound.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	deadline := time.Now().Add(4 * time.Second)
	for l.State().Handshakes == 0 {
		if time.Now().After(deadline) {
			t.Fatal("handshake never started")
		}
		time.Sleep(time.Millisecond)
	}
	if err := f.bound.Close(); err != nil {
		t.Fatal(err)
	}
	for l.State().Handshakes != 0 || l.State().Err == nil {
		if time.Now().After(deadline) {
			t.Fatal("listener failure did not cancel handshake", l.State())
		}
		time.Sleep(time.Millisecond)
	}
}
