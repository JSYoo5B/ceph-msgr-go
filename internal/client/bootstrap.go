package client

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func bootstrap(ctx context.Context, timeout time.Duration, connect func(context.Context) error) error {
	err := connect(ctx)
	if ctx.Err() != nil || !messenger.RetryableSetupError(err) {
		return err
	}
	// Tentacle can close a new authentication connection when temporarily
	// busy, or an individual endpoint can time out while the caller remains
	// live. No command has been admitted. Bound additional setup attempts by
	// ConnectTimeout and the caller's context, preserving both failure causes.
	retryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	backoff := 250 * time.Millisecond
	if short := timeout / 4; short < backoff {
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
		err = connect(retryCtx)
		// As on the first attempt, admission survives the setup deadline.
		if err == nil {
			return nil
		}
		if retryCtx.Err() != nil {
			return errors.Join(err, retryCtx.Err())
		}
		if !messenger.RetryableSetupError(err) {
			return err
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}
