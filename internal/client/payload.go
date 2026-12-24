package client

import (
	"context"
	"fmt"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type byteBudget struct {
	mu      sync.Mutex
	used    uint64
	changed chan struct{}
}

// Reserve admits a logical payload before encoding or taking a call slot.
// No session or client state lock participates in the wait. The caller
// releases the returned reference even when later admission fails.
func (c *Core) Reserve(ctx context.Context, owner <-chan struct{}, n uint64) (*payload.Lease, error) {
	limit := c.Config.MaxInFlightBytes
	if limit == 0 || n == 0 {
		return nil, nil
	}
	if n > limit {
		return nil, fmt.Errorf("ceph: payload exceeds MaxInFlightBytes: %w", messenger.ErrLimitExceeded)
	}
	b := &c.budget
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-c.Ctx.Done():
			return nil, messenger.ErrClosed
		case <-owner:
			return nil, messenger.ErrClosed
		default:
		}
		b.mu.Lock()
		if n <= limit-b.used {
			b.used += n
			b.mu.Unlock()
			return payload.New(func() { b.release(n) }), nil
		}
		if b.changed == nil {
			b.changed = make(chan struct{})
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.Ctx.Done():
			return nil, messenger.ErrClosed
		case <-owner:
			return nil, messenger.ErrClosed
		case <-changed:
		}
	}
}

func (b *byteBudget) release(n uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= n
	if b.changed != nil {
		close(b.changed)
		b.changed = nil
	}
}
