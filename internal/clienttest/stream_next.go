package clienttest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// StreamCase adapts one MON watch stream, built on a client core, to the
// tests of client.NextStreamItem shared by every package that owns such a
// stream. Next calls the stream's Next; Accept queues an empty item with
// Lock held; Stop is the stream's stop method; Lock is the core's lock.
type StreamCase struct {
	Next   func(context.Context) error
	Accept func()
	Stop   func(error)
	Lock   sync.Locker
}

// StreamFactory builds one stream on a new core whose lifetime is lifetime;
// the stream's own context is watch and cancel ends it.
type StreamFactory func(lifetime, watch context.Context, cancel context.CancelFunc) StreamCase

// StreamNextCanceledWait checks that a canceled call wins without consuming
// an accepted empty item, which then precedes the first terminal cause.
func StreamNextCanceledWait(t *testing.T, fixtures map[string]StreamFactory) {
	for name, makeStream := range fixtures {
		t.Run(name, func(t *testing.T) {
			watch, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := makeStream(context.Background(), watch, cancel)
			s.Accept()
			cause := errors.New("first stream cause")
			s.Stop(cause)
			s.Stop(errors.New("later stream cause"))
			canceled, cancelNext := context.WithCancel(context.Background())
			cancelNext()
			if err := s.Next(canceled); err != context.Canceled {
				t.Fatal("canceled wait did not win without consuming data", err)
			}
			if err := s.Next(context.Background()); err != nil {
				t.Fatal("accepted empty item did not precede terminal cause", err)
			}
			for range 2 {
				if err := s.Next(context.Background()); err != cause {
					t.Fatal("first terminal cause was not stable", err)
				}
			}
		})
	}
}

// StreamNextConcurrentCallers checks that one accepted empty item reaches
// exactly one of many concurrent callers and the rest see the first cause.
func StreamNextConcurrentCallers(t *testing.T, fixtures map[string]StreamFactory) {
	for name, makeStream := range fixtures {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			watch, stopWatch := context.WithCancel(context.Background())
			defer stopWatch()
			s := makeStream(context.Background(), watch, stopWatch)
			const callers = 16
			results := make(chan error, callers)
			var ready sync.WaitGroup
			ready.Add(callers)
			for range callers {
				go func() { ready.Done(); results <- s.Next(ctx) }()
			}
			ready.Wait()
			s.Lock.Lock()
			s.Accept()
			s.Lock.Unlock()
			cause := errors.New("accepted before terminal")
			s.Stop(cause)
			accepted := 0
			for range callers {
				select {
				case err := <-results:
					if err == nil {
						accepted++
					} else if err != cause {
						t.Error("caller lost first terminal cause", err)
					}
				case <-ctx.Done():
					t.Fatal("concurrent Next did not finish", ctx.Err())
				}
			}
			if accepted != 1 {
				t.Fatal("empty item transferred more or less than once", accepted)
			}
		})
	}
}

// StreamNextLifetimeStop checks that the end of the watch or of the client
// stops the stream outside the core lock, which the stream's cancellation
// takes again, with the cause of whichever ended.
func StreamNextLifetimeStop(t *testing.T, fixtures map[string]StreamFactory) {
	for name, makeStream := range fixtures {
		for _, clientStop := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "/watch", true: "/client"}[clientStop], func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				lifetime, cancelClient := context.WithCancel(context.Background())
				defer cancelClient()
				watch, cancelWatch := context.WithCancel(context.Background())
				defer cancelWatch()
				var lock sync.Locker
				// Reentrant cancellation must not deadlock on the core lock.
				s := makeStream(lifetime, watch, func() {
					lock.Lock()
					stopped := lifetime.Err() != nil || watch.Err() != nil
					lock.Unlock()
					if !stopped {
						t.Error("stream stopped while both lifetimes were active")
					}
					cancelWatch()
				})
				lock = s.Lock
				want := error(context.Canceled)
				if clientStop {
					want = messenger.ErrClosed
					cancelClient()
				} else {
					cancelWatch()
				}
				result := make(chan error, 1)
				go func() { result <- s.Next(ctx) }()
				select {
				case err := <-result:
					if err != want {
						t.Fatal("lifetime stop lost cause", err, want)
					}
				case <-ctx.Done():
					t.Fatal("lifetime stop held the client lock", ctx.Err())
				}
			})
		}
	}
}
