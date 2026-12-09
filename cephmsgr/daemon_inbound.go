package cephmsgr

import (
	"context"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// inboundQueue is one daemon-role session's undelivered messages, in
// arrival order, bounded in bytes. A message that would pass the bound
// behind undelivered ones is refused, never dropped; what that refusal
// ends is the caller's rule. A message the frame reader admitted is always
// queued when nothing is undelivered, whatever its cost.
type inboundQueue[T any] struct {
	mu      sync.Mutex
	changed chan struct{}
	queue   []T
	sizes   []uint64
	bytes   uint64
	max     uint64
	// expired is set once next reported the session's end: a message its
	// reader still delivers after that is discarded, as nobody reads it.
	expired bool
}

func newInboundQueue[T any](max uint64) *inboundQueue[T] {
	return &inboundQueue[T]{changed: make(chan struct{}), max: max}
}

// messageCost bounds a queued message: its segments, counted twice for the
// raw copy and a decoded form, and a fixed overhead.
func messageCost(m msgr.MessageData) uint64 {
	return 256 + 2*(uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)))
}

// push appends m, refusing it when the queue holds messages and would
// exceed its bound.
func (q *inboundQueue[T]) push(m T, size uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.expired {
		return true
	}
	if len(q.queue) > 0 && q.bytes+size > q.max {
		return false
	}
	q.queue = append(q.queue, m)
	q.sizes = append(q.sizes, size)
	q.bytes += size
	close(q.changed)
	q.changed = make(chan struct{})
	return true
}

// next returns the oldest message, or, once the queue is empty and s has
// ended, expire applied to s's cause. A canceled wait consumes nothing,
// also with a message queued: cancellation is decided under the queue lock
// immediately before the dequeue.
func (q *inboundQueue[T]) next(ctx context.Context, s *session.Session, expire func(error) error) (T, error) {
	var zero T
	done := ctx.Done()
	for {
		q.mu.Lock()
		if signaled(done) {
			q.mu.Unlock()
			return zero, ctx.Err()
		}
		if len(q.queue) > 0 {
			m := q.queue[0]
			q.bytes -= q.sizes[0]
			q.queue[0] = zero
			q.queue, q.sizes = q.queue[1:], q.sizes[1:]
			q.mu.Unlock()
			return m, nil
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-changed:
		case <-s.Done():
			q.mu.Lock()
			empty := len(q.queue) == 0
			q.expired = q.expired || empty
			q.mu.Unlock()
			if empty {
				return zero, expire(s.Err())
			}
		case <-done:
			return zero, ctx.Err()
		}
	}
}
