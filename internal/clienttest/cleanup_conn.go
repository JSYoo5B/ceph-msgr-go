package clienttest

import (
	"net"
	"sync"
)

// CleanupConn holds the first Close of a connection open until Release is
// closed: it closes the underlying connection to unblock I/O, closes Closing,
// then finishes by closing Cleaned once Release is closed.
type CleanupConn struct {
	net.Conn
	Closing, Cleaned, Release chan struct{}
	once                      sync.Once
}

func (c *CleanupConn) Close() error {
	c.once.Do(func() {
		_ = c.Conn.Close() // Unblock I/O before finishing the connection's cleanup.
		close(c.Closing)
		<-c.Release
		close(c.Cleaned)
	})
	return nil
}
