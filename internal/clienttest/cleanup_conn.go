package clienttest

import (
	"net"
	"sync/atomic"
)

// CleanupConn holds the first Close of a connection open until Release is
// closed: it closes the underlying connection to unblock I/O, closes Closing,
// then finishes by closing Cleaned once Release is closed.
type CleanupConn struct {
	net.Conn
	Closing, Cleaned, Release chan struct{}
	// Detached lets later Close calls return while the first is blocked.
	Detached bool
	closed   atomic.Bool
}

func (c *CleanupConn) Close() error {
	if c.closed.Swap(true) {
		if !c.Detached {
			<-c.Cleaned
		}
		return nil
	}
	err := c.Conn.Close()
	close(c.Closing)
	<-c.Release
	close(c.Cleaned)
	if c.Detached {
		return err
	}
	return nil
}
