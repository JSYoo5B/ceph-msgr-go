package daemontest

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// UnusedAddress is a msgr2 address nothing listens on.
func UnusedAddress(t *testing.T, nonce uint32) ceph.Address {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a := ceph.Address{Type: ceph.AddressMsgr2, Nonce: nonce, Endpoint: l.Addr().(*net.TCPAddr).AddrPort()}
	_ = l.Close()
	return a
}

// PausingListener holds the first accepted handshake once it clears its
// deadline, just before it installs and publishes its lossless link.
type PausingListener struct {
	net.Listener
	once            sync.Once
	Entered, Resume chan struct{}
}

type pausingConn struct {
	net.Conn
	l *PausingListener
}

func (l *PausingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &pausingConn{Conn: c, l: l}, nil
}

func (c *pausingConn) SetDeadline(d time.Time) error {
	if d.IsZero() {
		c.l.once.Do(func() {
			close(c.l.Entered)
			<-c.l.Resume
		})
	}
	return c.Conn.SetDeadline(d)
}

// Bounded is a context that ends after 5 s or with t.
func Bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// ReleaseAfterWaiters releases a held handshake once every joining Dial
// has reached the lossless admission select. Allocate one slot per joiner.
func ReleaseAfterWaiters(t *testing.T, ctx context.Context, ready <-chan struct{}, release chan struct{}) {
	t.Helper()
	defer close(release)
	for i := range cap(ready) {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatalf("only %d of %d callers joined the pending handshake: %v", i, cap(ready), ctx.Err())
		}
	}
}

// CheckListenerFailure holds a TCP handshake open, fails the listener and
// waits for both the terminal cause and retirement of the handshake.
func CheckListenerFailure(t *testing.T, address string, listener net.Listener, state func() (int, error)) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ctx := Bounded(t)
	clienttest.WaitFor(t, ctx, "stalled handshake", func() bool { n, _ := state(); return n > 0 })
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	clienttest.WaitFor(t, ctx, "handshake cancellation on listener failure", func() bool {
		n, err := state()
		return n == 0 && err != nil
	})
}
