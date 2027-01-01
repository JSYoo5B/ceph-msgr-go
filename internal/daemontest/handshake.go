package daemontest

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// WithTCPPeers keeps the fake monitor dialer and uses TCP for other endpoints.
func WithTCPPeers(mon func(context.Context, string, string) (net.Conn, error)) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if endpoint == FakeMonEndpoint {
			return mon(ctx, network, endpoint)
		}
		return (&net.Dialer{}).DialContext(ctx, network, endpoint)
	}
}

// CheckHandshakeEnd interrupts setup after the peer sees the first banner
// byte. Caller cancellation leaves the daemon usable for the second dial.
func CheckHandshakeEnd(t *testing.T, shutdown func() error, dial func(context.Context, ceph.Address) error) {
	t.Helper()
	for _, end := range []string{"cancel", "close"} {
		t.Run(end, func(t *testing.T) {
			ctx := Bounded(t)
			l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = l.Close() }()
			deadline, _ := ctx.Deadline()
			if err := l.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			address := ceph.Address{Type: ceph.AddressMsgr2, Endpoint: l.Addr().(*net.TCPAddr).AddrPort()}
			attempt, cancel := context.WithCancel(ctx)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- dial(attempt, address) }()
			c, err := l.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if err := c.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			if end == "cancel" {
				cancel()
			} else if err := shutdown(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if end == "cancel" {
					if !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
						t.Fatal("caller cancellation", err)
					}
				} else if !errors.Is(err, messenger.ErrClosed) || attempt.Err() != nil {
					t.Fatal("daemon shutdown", err, attempt.Err())
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
