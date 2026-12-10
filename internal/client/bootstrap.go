package client

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

func (c *Core) bootstrap(ctx context.Context) error {
	err := c.ConnectMonitor(ctx)
	if ctx.Err() != nil || !session.RetryableSetupError(err) {
		return err
	}
	// Tentacle can close a new authentication connection when temporarily
	// busy, or an individual endpoint can time out while the caller remains
	// live. No command has been admitted. Bound additional setup attempts by
	// ConnectTimeout and the caller's context, preserving both failure causes.
	retryCtx, cancel := context.WithTimeout(ctx, c.Config.ConnectTimeout)
	defer cancel()
	backoff := 250 * time.Millisecond
	if short := c.Config.ConnectTimeout / 4; short < backoff {
		backoff = max(short, time.Nanosecond)
	}
	for {
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-retryCtx.Done():
			timer.Stop()
			return errors.Join(err, retryCtx.Err())
		}
		err = c.ConnectMonitor(retryCtx)
		if retryCtx.Err() != nil {
			return errors.Join(err, retryCtx.Err())
		}
		if !session.RetryableSetupError(err) {
			return err
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}
