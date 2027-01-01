package testcluster

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestLostReplyConnDiscardedWriteNeverReachesPeer(t *testing.T) {
	local, peer := net.Pipe()
	defer cleanuptest.Close(peer)
	var armed, drop atomic.Bool
	drop.Store(true)
	var discarded atomic.Int32
	c := &LostReplyConn{Conn: local, Armed: &armed, DropWrites: &drop,
		SignalWriteDropped: func() { discarded.Add(1) }, Closed: make(chan struct{})}
	defer cleanuptest.Close(c)
	if err := local.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Write([]byte("discarded")); err != nil || n != 9 || discarded.Load() != 1 {
		t.Fatal("fault did not report the local write", n, err)
	}
	// A dropped write must leave the pipe empty through the read deadline.
	_ = peer.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if n, err := peer.Read(make([]byte, 16)); n != 0 || err == nil {
		t.Fatal("discarded bytes reached the peer", n, err)
	}
}

func TestLostReplyConnCloseReleasesWithheldRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, peer := net.Pipe()
		defer cleanuptest.Close(peer)
		var armed atomic.Bool
		armed.Store(true)
		blocked, result := make(chan struct{}), make(chan error, 1)
		c := &LostReplyConn{Conn: local, Armed: &armed, Closed: make(chan struct{}),
			SignalBlocked: func() { close(blocked) }}
		defer cleanuptest.Close(c)
		go func() { _, err := c.Read(make([]byte, 16)); result <- err }()
		if err := peer.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if _, err := peer.Write([]byte("reply")); err != nil {
			t.Fatal(err)
		}
		select {
		case <-blocked:
		case <-time.After(time.Second):
			t.Fatal("read fault did not activate")
		}
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatal("withheld read returned early", err)
		default:
		}
		_ = c.Close()
		select {
		case err := <-result:
			if !errors.Is(err, net.ErrClosed) {
				t.Fatal("withheld read lost close cause", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close did not release the read")
		}
	})
}
