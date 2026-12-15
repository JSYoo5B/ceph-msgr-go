package control

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// countingDoneContext counts the calls of Done, the wait points of a call.
type countingDoneContext struct {
	context.Context
	waits atomic.Int32
}

func (c *countingDoneContext) Done() <-chan struct{} {
	c.waits.Add(1)
	return c.Context.Done()
}

// TestCloseDuringMonitorRecoveryReleasesWaiterAndJoinsSetup closes the client
// while background recovery of a lost MON session is held in its dial or in
// its handshake and a command waits for that recovery. Close must end the held
// setup through the client's own lifetime, join the recovery worker, release
// the waiting command with a known messenger.ErrClosed (nothing was sent) and leave no
// session or admission slot behind. ConnectTimeout is longer than the test's
// bound, so only Close can end the held setup in time.
func TestCloseDuringMonitorRecoveryReleasesWaiterAndJoinsSetup(t *testing.T) {
	for _, stage := range []string{"dial", "handshake"} {
		t.Run(stage, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			options.ConnectTimeout = time.Minute
			dial := options.DialContext
			var dials atomic.Int32
			recovering, release := make(chan struct{}), make(chan struct{})
			var recoveringOnce sync.Once
			ended := make(chan error, 1)
			options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				if dials.Add(1) == 1 {
					return dial(ctx, network, endpoint)
				}
				if stage == "dial" {
					recoveringOnce.Do(func() { close(recovering) })
					select {
					case <-ctx.Done():
					case <-release:
					}
					ended <- ctx.Err()
					return nil, errors.New("test: held recovery dial released")
				}
				client, peer := net.Pipe()
				go func() {
					// A peer that accepts the connection and never answers
					// the banner holds the handshake.
					go func() { <-release; _ = peer.Close() }()
					_, err := io.Copy(io.Discard, peer)
					_ = peer.Close()
					ended <- err
				}()
				recoveringOnce.Do(func() { close(recovering) })
				return client, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			// Cleanups run last in first out: a failed run releases the held
			// setup before its final Close, so a regression fails, not hangs.
			t.Cleanup(func() { _ = c.Close() })
			t.Cleanup(func() { close(release) })
			c.core.Mu.Lock()
			mon := c.core.Mon
			c.core.Mu.Unlock()
			mon.Fail(errors.New("test: injected MON connection loss"))
			select {
			case <-recovering:
			case <-ctx.Done():
				t.Fatal("recovery did not start", ctx.Err())
			}
			// Recovery is held and publishes nothing, so the command can
			// only take its slot and wait in the MON wait: its second
			// wait point.
			waiter := &countingDoneContext{Context: ctx}
			result := make(chan error, 1)
			go func() {
				_, err := c.MonCommand(waiter, ceph.Command{JSON: []byte(`{"prefix":"mutation"}`)})
				result <- err
			}()
			clienttest.WaitFor(t, ctx, "the command waiting for MON recovery", func() bool {
				return waiter.waits.Load() >= 2 && len(c.core.Calls) == 1
			})
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("Close did not end the held MON recovery", ctx.Err())
			}
			select {
			case err := <-result:
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
					t.Fatal("the waiting command lost its known closed outcome", err)
				}
			case <-ctx.Done():
				t.Fatal("Close did not release the waiting command", ctx.Err())
			}
			select {
			case err := <-ended:
				if stage == "dial" && !errors.Is(err, context.Canceled) {
					t.Fatal("the held dial ended without the client's cancellation", err)
				}
			case <-ctx.Done():
				t.Fatal("the held recovery setup outlived Close", ctx.Err())
			}
			c.core.Mu.Lock()
			sessions := len(c.core.Sessions)
			c.core.Mu.Unlock()
			if sessions != 0 || len(c.core.Calls) != 0 || dials.Load() != 2 {
				t.Fatal("Close left sessions, admission slots or a later dial", sessions, len(c.core.Calls), dials.Load())
			}
			if err := c.Close(); err != nil {
				t.Fatal("repeated Close", err)
			}
		})
	}
}
