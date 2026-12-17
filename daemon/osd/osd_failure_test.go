package osd

import (
	"net"
	"testing"
	"time"
)

func TestOSDListenerFailureCancelsHandshake(t *testing.T) {
	l := newPeerListenerFixture(t, MessengerPublic, nil).listener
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
	if err := l.options.Listener.Close(); err != nil {
		t.Fatal(err)
	}
	for l.State().Handshakes != 0 || l.State().Err == nil {
		if time.Now().After(deadline) {
			t.Fatal("listener failure did not cancel handshake", l.State())
		}
		time.Sleep(time.Millisecond)
	}
}
