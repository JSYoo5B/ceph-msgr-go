package client

import (
	"context"
	"errors"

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
// With a nil core the poll function owns its lock and only local waits apply.
func NextStreamItem[T any](ctx context.Context, c *Core, watch context.Context, pollLocked func() (T, bool, <-chan struct{}, error), stop func(error), session ...*messenger.Session) (T, error) {
	var zero T
	var lifetime, owner, ended <-chan struct{}
	if len(session) > 0 && session[0] != nil {
		ended = session[0].Done()
	} else if watch != nil {
		lifetime = watch.Done()
		owner = c.Ctx.Done()
	}
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		if c != nil {
			c.Mu.Lock()
		}
		next, available, changed, err := pollLocked()
		if c != nil {
			c.Mu.Unlock()
		}
		if available {
			return next, nil
		}
		if err != nil {
			return zero, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ended:
			stop(session[0].Err())
		case <-lifetime:
			stop(watch.Err())
		case <-owner:
			stop(messenger.ErrClosed)
		}
	}
}
