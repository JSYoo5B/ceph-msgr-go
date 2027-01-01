package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// seedPathFault affects only this client's fixture MON-a TCP path. It leaves
// daemon processes and quorum running and delegates every allowed dial to the
// original fixture dialer (or the default Go dialer).
type seedPathFault struct {
	mu          sync.Mutex
	dial        func(context.Context, string, string) (net.Conn, error)
	latest      net.Conn
	blocked     bool
	successful  int
	beforeFault int
	rejected    int
}

type seedPathFaultStats struct {
	Blocked     bool
	Successful  int
	BeforeFault int
	Rejected    int
}

func installSeedPathFault(options *control.Options) *seedPathFault {
	dial := options.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	f := &seedPathFault{dial: dial}
	options.DialContext = f.dialContext
	return f
}

func seedPathBlocked(ctx context.Context, network string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, &net.OpError{Op: "dial", Net: network, Err: io.EOF}
}

func (f *seedPathFault) dialContext(ctx context.Context, network, endpoint string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, role, err := testcluster.SplitPeer(endpoint)
	isSeed := err == nil && role == "mon.a"
	f.mu.Lock()
	blocked := isSeed && f.blocked
	if blocked {
		f.rejected++
	}
	f.mu.Unlock()
	if blocked {
		return seedPathBlocked(ctx, network)
	}
	conn, err := f.dial(ctx, network, endpoint)
	if err != nil || !isSeed {
		return conn, err
	}
	f.mu.Lock()
	if f.blocked {
		// A dial started before the fault must not win after the blacklist.
		f.rejected++
		f.mu.Unlock()
		_ = conn.Close()
		return seedPathBlocked(ctx, network)
	}
	f.latest = conn
	f.successful++
	f.mu.Unlock()
	return conn, nil
}

func (f *seedPathFault) interrupt() error {
	f.mu.Lock()
	if f.blocked {
		f.mu.Unlock()
		return fmt.Errorf("fixture seed path is already blocked")
	}
	f.blocked = true // Blacklist new dials before closing the recorded socket.
	f.beforeFault = f.successful
	conn := f.latest
	f.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("no successful sole-seed TCP connection was recorded")
	}
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (f *seedPathFault) cleanupAfterClientClose(t *testing.T, c *control.Client) {
	t.Helper()
	t.Cleanup(func() {
		// This cleanup is independent of an expired test context and needs no
		// daemon-control IPC. Close joins workers before the seed is restored.
		if err := c.Close(); err != nil {
			t.Error("close client before restoring its seed path", err)
		}
		f.mu.Lock()
		f.blocked = false
		f.mu.Unlock()
	})
}

func (f *seedPathFault) stats() seedPathFaultStats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return seedPathFaultStats{f.blocked, f.successful, f.beforeFault, f.rejected}
}

func (f *seedPathFault) assertHeld(t *testing.T) seedPathFaultStats {
	t.Helper()
	stats := f.stats()
	if !stats.Blocked || stats.Successful != stats.BeforeFault || stats.Rejected == 0 {
		t.Fatal("sole-seed blacklist was not sustained through recovery and Close", stats)
	}
	return stats
}

type seedPathProbeConn struct {
	net.Conn
	closed  atomic.Bool
	onClose func()
}

func (c *seedPathProbeConn) Close() error {
	c.onClose()
	c.closed.Store(true)
	return c.Conn.Close()
}

type seedPathProbeContext struct {
	context.Context
	onErr func()
}

func (ctx seedPathProbeContext) Err() error {
	ctx.onErr()
	return ctx.Context.Err()
}
