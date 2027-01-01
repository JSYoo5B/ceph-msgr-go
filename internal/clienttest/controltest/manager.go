package controltest

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ManagerSetup exercises a command or a service registration through the
// common MGR setup gate. Occupied reports calls or reserved service names.
type ManagerSetup struct {
	Options  func(*testing.T) control.Options
	Call     func(context.Context, *control.Client) error
	Occupied func(*control.Client) int
}

func (setup ManagerSetup) dial(t *testing.T) (*control.Client, context.Context, *atomic.Int32) {
	t.Helper()
	options := setup.Options(t)
	dial := options.DialContext
	var dials atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":6800") || strings.HasSuffix(endpoint, ":6801") {
			dials.Add(1)
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	t.Cleanup(cancel)
	return Dial(t, ctx, options), ctx, &dials
}

// CheckGate verifies that a waiter cannot take ownership of another setup.
func (setup ManagerSetup) CheckGate(t *testing.T) {
	t.Helper()
	for _, ending := range []string{"cancel", "client-close"} {
		t.Run(ending, func(t *testing.T) {
			c, ctx, dials := setup.dial(t)
			// Keep another setup's admission occupied without starting a
			// handshake. The waiting call must neither dial nor release it.
			client.Of(c).MgrGate <- struct{}{}
			held := true
			defer func() {
				if held && len(client.Of(c).MgrGate) != 0 {
					<-client.Of(c).MgrGate
				}
			}()
			call, cancel := context.WithCancel(ctx)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- setup.Call(call, c) }()
			clienttest.WaitFor(t, ctx, "MGR setup admission", func() bool { return setup.Occupied(c) == 1 })
			want := context.Canceled
			if ending == "client-close" {
				want = messenger.ErrClosed
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
			select {
			case err := <-result:
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, want) || errors.As(err, &unknown) {
					t.Fatal("gate wait lost known-unsent classification", err)
				}
			case <-ctx.Done():
				t.Fatal("gate wait did not finish", ctx.Err())
			}
			reserved := setup.Occupied(c)
			if len(client.Of(c).MgrGate) != 1 || len(client.Of(c).Calls) != 0 || reserved != 0 || dials.Load() != 0 {
				t.Fatal("gate owner or call capacity changed", len(client.Of(c).MgrGate), len(client.Of(c).Calls), reserved, dials.Load())
			}
			if ending == "cancel" {
				<-client.Of(c).MgrGate
				held = false
				if err := setup.Call(ctx, c); err != nil {
					t.Fatal("explicit next call could not reuse setup capacity", err)
				}
				if len(client.Of(c).MgrGate) != 0 {
					t.Fatal("completed setup retained the gate")
				}
			}
		})
	}
	t.Run("already closed", func(t *testing.T) {
		c, ctx, dials := setup.dial(t)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		call, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		err := setup.Call(call, c)
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
			t.Fatal("closed client admitted MGR setup", err)
		}
		if len(client.Of(c).MgrGate) != 0 {
			t.Fatal("refused setup retained the gate")
		}

		if dials.Load() != 0 {
			t.Fatal("closed client dialed the MGR", dials.Load())
		}
	})
}

// CheckShutdown runs in a synctest bubble and holds the first connection close until the test releases it.
func (setup ManagerSetup) CheckShutdown(t *testing.T) {
	t.Helper()
	options := setup.Options(t)
	dial := options.DialContext
	conn, peer := net.Pipe()
	release := make(chan struct{})
	var releaseOnce sync.Once
	finishCleanup := func() { releaseOnce.Do(func() { close(release) }) }
	held := &clienttest.CleanupConn{Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
	started := make(chan struct{})
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":6800") {
			close(started)
			return held, nil
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	t.Cleanup(func() {
		finishCleanup()
		_ = peer.Close()
		_ = held.Close()
		if c != nil {
			_ = c.Close()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	called := make(chan error, 1)
	go func() {
		called <- setup.Call(ctx, c)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case <-held.Closing:
	case <-ctx.Done():
		t.Fatal("Close did not cancel MGR handshake I/O", ctx.Err())
	}
	synctest.Wait()
	select {
	case err := <-closed:
		t.Fatal("Close returned before MGR handshake connection cleanup", err)
	default:
	}
	finishCleanup()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not finish after handshake cleanup", ctx.Err())
	}
	select {
	case <-held.Cleaned:
	default:
		t.Fatal("connection cleanup outlived Close")
	}
	select {
	case err := <-called:
		want := messenger.ErrClosed
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, want) || errors.As(err, &unknown) {
			t.Fatal("unsubmitted MGR call lost its known closed outcome", err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not release MGR setup caller", ctx.Err())
	}
}
