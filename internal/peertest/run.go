package peertest

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// Check accepts transport shutdown, but preserves protocol-check failures.
func Check(t testing.TB, err error) {
	t.Helper()
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) && !errors.Is(err, net.ErrClosed) {
		t.Errorf("scripted peer: %v", err)
	}
}

// Run joins the peer during cleanup even when the client aborts early.
func Run(t testing.TB, c net.Conn, serve func() error) {
	t.Helper()
	done := make(chan error, 1)
	t.Cleanup(func() {
		_ = c.Close()
		select {
		case err := <-done:
			Check(t, err)
		case <-time.After(5 * time.Second):
			t.Error("scripted peer did not stop")
		}
	})
	go func() { done <- serve() }()
}
