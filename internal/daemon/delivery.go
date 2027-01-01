package daemon

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Queue is one daemon-role session's undelivered messages, in
// arrival order, bounded in bytes. A message that would pass the bound
// behind undelivered ones is refused, never dropped; what that refusal
// ends is the caller's rule. A message the frame reader admitted is always
// queued when nothing is undelivered, whatever its cost.
type Queue[T any] struct {
	mu      sync.Mutex
	changed chan struct{}
	queue   []T
	sizes   []uint64
	bytes   uint64
	max     uint64
	count   int
	// expired is set once Next reported the session's end: a message its
	// reader still delivers after that is discarded, as nobody reads it.
	expired bool
}

// NewQueue returns an empty queue bounded at max bytes.
func NewQueue[T any](max uint64) *Queue[T] {
	return &Queue[T]{changed: make(chan struct{}), max: max}
}

// NewCountedQueue also limits the number of queued messages to count.
func NewCountedQueue[T any](max uint64, count int) *Queue[T] {
	q := NewQueue[T](max)
	q.count = count
	return q
}

// Cost bounds a queued message: its segments, counted twice for the
// raw copy and a decoded form, and a fixed overhead.
func Cost(m message.Message) uint64 {
	return 256 + 2*(uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)))
}

// Push appends m, refusing it when the queue holds messages and would
// exceed its bound.
func (q *Queue[T]) Push(m T, size uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.expired {
		return true
	}
	if (q.count > 0 && len(q.queue) >= q.count) || (len(q.queue) > 0 && q.bytes+size > q.max) {
		return false
	}
	q.queue = append(q.queue, m)
	q.sizes = append(q.sizes, size)
	q.bytes += size
	close(q.changed)
	q.changed = make(chan struct{})
	return true
}

// Next returns the oldest message, or, once the queue is empty and s has
// ended, expire applied to s's cause. A canceled wait consumes nothing,
// also with a message queued: cancellation is decided under the queue lock
// immediately before the dequeue.
func (q *Queue[T]) Next(ctx context.Context, s *messenger.Session, expire func(error) error) (T, error) {
	var zero T
	done := ctx.Done()
	for {
		q.mu.Lock()
		if Signaled(done) {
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

// Signaled reports, without blocking, whether done is closed. Callers
// take a context's Done channel before their lock and receive from it
// under the lock, so a cancellation decision commits with the dequeue or
// start it guards without calling a context method under the lock.
func Signaled(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// Limit resolves a role's MaxInboundBytes against its frame limit
// (default 64 MiB, at most 1 GiB).
func Limit(configured int, frame uint32) (uint64, error) {
	if configured == 0 {
		configured = 64 << 20
	}
	if configured < int(frame) || configured > 1<<30 {
		return 0, errors.New("ceph: MaxInboundBytes must be between MaxFrameSize and 1 GiB")
	}
	return uint64(configured), nil
}

// The states of a reply handle: open, a reply being written, answered or
// expired. A role guards a handle's state with its session's lock.
const (
	ReplyOpen uint8 = iota
	ReplySending
	ReplyDone
)

// NotSent wraps cause as a refused send (messenger.ErrNotSent).
func NotSent(cause error) error {
	if errors.Is(cause, messenger.ErrNotSent) {
		return cause
	}
	return fmt.Errorf("%w: %w", messenger.ErrNotSent, cause)
}

// Deliver writes to a lossy peer. Keep uncertain writes distinct from
// refusals when shutdown races the writer.
func Deliver(ctx context.Context, s *messenger.Session, m message.Message, expire func(error) error) error {
	if cause := s.Err(); cause != nil {
		return expire(cause)
	}
	err := s.Deliver(ctx, m)
	var unknown *messenger.OutcomeUnknownError
	if err != nil && !errors.As(err, &unknown) && errors.Is(err, messenger.ErrNotSent) && ctx.Err() == nil {
		if cause := s.Err(); cause != nil {
			return expire(cause)
		}
	}
	return err
}

// Len returns the number of undelivered messages.
func (q *Queue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.queue)
}
