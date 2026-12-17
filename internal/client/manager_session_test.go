package client

import (
	"net"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestManagerPeerID(t *testing.T) {
	if (ManagerBinding{}).peerID() != nil {
		t.Fatal("zero GID requested an identity check")
	}
	if id := (ManagerBinding{gid: 42}).peerID(); id == nil || *id != 42 {
		t.Fatal("missing manager identity check")
	}
}

func TestInvalidManagerSessionNeverBinds(t *testing.T) {
	c := &Core{Config: Config{KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second}}
	for _, h := range []*ManagerHooks{nil, {Close: func(error) { t.Error("closed unbound service") }}} {
		local, peer := net.Pipe()
		s, err := c.newManagerSession(&messenger.Transport{Conn: local}, ManagerBinding{}, h)
		_ = peer.Close()
		if err == nil || s != nil || c.Mgr != nil {
			t.Fatalf("invalid session published: %p, %v", s, err)
		}
	}
}
