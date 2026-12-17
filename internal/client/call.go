package client

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// AcquireCall reserves one slot until ReleaseCall. A non-nil owner channel
// also cancels admission when a shorter-lived connection or session ends.
func (c *Core) AcquireCall(ctx context.Context, owner <-chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.Ctx.Err() != nil {
		return messenger.ErrClosed
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.Ctx.Done():
		return messenger.ErrClosed
	case <-owner:
		return messenger.ErrClosed
	case c.Calls <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		c.ReleaseCall()
		return err
	}
	select {
	case <-c.Ctx.Done():
	case <-owner:
	default:
		return nil
	}
	c.ReleaseCall()
	return messenger.ErrClosed
}

// ReleaseCall returns one acquired slot.
func (c *Core) ReleaseCall() { <-c.Calls }

// CallMonitor retries only a retirement that rejected the call before writing.
// The returned session owns the reply and can be failed on a decode error.
func (c *Core) CallMonitor(ctx context.Context, m message.Message) (*messenger.Session, message.Message, error) {
	for {
		s, err := c.Monitor(ctx)
		if err != nil {
			return nil, message.Message{}, err
		}
		reply, err := s.Call(ctx, m)
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, messenger.ErrRetired) || errors.As(err, &unknown) {
			return s, reply, err
		}
	}
}
