package client

import (
	"context"
	"errors"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// FatalSessionError reports whether err, the cause of a MON session failure,
// is a protocol or authentication fault that a MON watch keeps as its terminal
// cause instead of following the next admitted session.
func FatalSessionError(err error) bool {
	var rejection *ceph.AuthenticationError
	return errors.As(err, &rejection) || errors.Is(err, message.ErrFrame) || errors.Is(err, transport.ErrCRC) || errors.Is(err, transport.ErrAuthentication) || errors.Is(err, transport.ErrNonce) || errors.Is(err, wire.ErrVersion) || errors.Is(err, wire.ErrLimit) || errors.Is(err, cephx.ErrIntegrity)
}

// NextStreamItem owns only the common local-wait policy of client
// streams. pollLocked transfers an accepted item or snapshots the terminal
// cause and notification under c.Mu; each stream retains its own queue,
// accounting, admission and stop semantics. In particular, stop runs outside
// c.Mu because cancellation and session-error inspection may invoke caller
// code. No registration or network work occurs here.
// A session takes precedence over owner cancellation for its terminal cause.
func NextStreamItem[T any](ctx context.Context, c *Core, watch context.Context, pollLocked func() (T, bool, <-chan struct{}, error), stop func(error), session ...*messenger.Session) (T, error) {
	var sources streamSources
	if len(session) > 0 && session[0] != nil {
		sources.ended = session[0].Done()
		sources.session = session[0]
	} else if watch != nil {
		sources.lifetime = watch.Done()
		sources.watch = watch
		sources.owner = c.Ctx.Done()
	}
	return nextItem(ctx, &c.Mu, pollLocked, sources, stop)
}

// NextSessionItem polls a session queue under mu. Only the local wait
// can be canceled. The queue itself supplies its terminal error.
func NextSessionItem[T any](ctx context.Context, mu *sync.Mutex, pollLocked func() (T, bool, <-chan struct{}, error)) (T, error) {
	return nextItem(ctx, mu, pollLocked, streamSources{}, nil)
}

type streamSources struct {
	lifetime, owner, ended <-chan struct{}
	watch                  context.Context
	session                *messenger.Session
}

func nextItem[T any](ctx context.Context, mu *sync.Mutex, pollLocked func() (T, bool, <-chan struct{}, error), sources streamSources, stop func(error)) (T, error) {
	var zero T
	done := ctx.Done()
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		mu.Lock()
		// A publisher may have held mu through cancellation. Sample the
		// channel again before transferring ownership, without calling ctx.
		select {
		case <-done:
			mu.Unlock()
			return zero, ctx.Err()
		default:
		}
		next, available, changed, err := pollLocked()
		mu.Unlock()
		if available {
			return next, nil
		}
		if err != nil {
			return zero, err
		}
		select {
		case <-changed:
		case <-done:
			return zero, ctx.Err()
		case <-sources.ended:
			stop(sources.session.Err())
		case <-sources.lifetime:
			stop(sources.watch.Err())
		case <-sources.owner:
			stop(messenger.ErrClosed)
		}
	}
}
