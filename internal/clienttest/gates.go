package clienttest

import (
	"context"
	"encoding/base64"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// CredentialKey returns Credential as a parsed key and its encoded secret.
func CredentialKey(t testing.TB) (ceph.Key, []byte) {
	encoded := Credential()
	k, err := ceph.ParseKey(base64.StdEncoding.EncodeToString(encoded))
	if err != nil {
		t.Fatal(err)
	}
	return k, encoded
}

// AwaitCleanup fails the test unless ch closes before ctx ends.
func AwaitCleanup(t *testing.T, ctx context.Context, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal("connection cleanup did not reach its barrier", ctx.Err())
	}
}

// AwaitState polls snapshot every millisecond until matches accepts it, and
// fails the test when ctx ends first.
func AwaitState[S any](t *testing.T, ctx context.Context, snapshot func() S, matches func(S) bool) S {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		state := snapshot()
		if matches(state) {
			return state
		}
		select {
		case <-ctx.Done():
			t.Fatal("client state did not settle", ctx.Err(), state)
		case <-ticker.C:
		}
	}
}

// LoopGate is a context whose next Err call, once Armed, closes Entered and
// blocks until Unblock, so a test can pause a worker at its next
// cancellation check.
type LoopGate struct {
	context.Context
	Armed   atomic.Bool
	Entered chan struct{}
	Release chan struct{}
	once    sync.Once
}

func (g *LoopGate) Err() error {
	if g.Armed.CompareAndSwap(true, false) {
		close(g.Entered)
		<-g.Release
	}
	return g.Context.Err()
}

// Pause arms g and calls wake every millisecond until the worker is paused at
// its next Err call, and fails the test when ctx ends first. One wake is not
// enough for a running worker: it can pass Err while g is still disarmed and
// only then start waiting for the state change that wake already published.
// Before the worker starts, store Armed instead.
func (g *LoopGate) Pause(t *testing.T, ctx context.Context, wake func()) {
	t.Helper()
	g.Armed.Store(true)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		wake()
		select {
		case <-g.Entered:
			return
		case <-ctx.Done():
			t.Fatal("worker did not reach its gate", ctx.Err())
		case <-ticker.C:
		}
	}
}

// Unblock releases a paused Err call, and every later one; it is idempotent.
func (g *LoopGate) Unblock() { g.once.Do(func() { close(g.Release) }) }

// DetachedCleanupConn holds its first Close open until Release is closed:
// it closes the underlying connection, closes Closing, then closes Cleaned
// once Release is closed. Later Close calls return at once.
type DetachedCleanupConn struct {
	net.Conn
	Closing, Cleaned, Release chan struct{}
	closed                    atomic.Bool
}

func (c *DetachedCleanupConn) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	err := c.Conn.Close()
	close(c.Closing)
	<-c.Release
	close(c.Cleaned)
	return err
}

// ObserveWait reports the first evaluation of Done. Use it on a path
// whose only Done call is the wait select, with one buffered slot per caller.
func ObserveWait(ctx context.Context, ready chan<- struct{}) context.Context {
	return &waitObserver{Context: ctx, ready: ready}
}

type waitObserver struct {
	context.Context
	ready chan<- struct{}
	once  sync.Once
}

func (w *waitObserver) Done() <-chan struct{} {
	w.once.Do(func() { w.ready <- struct{}{} })
	return w.Context.Done()
}
