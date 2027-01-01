package daemon

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Reply is shared by all copies of a request. Only the attempt that
// claimed it can release it, and only before writing or queueing.
type Reply struct{ claimed atomic.Bool }

func (r *Reply) Claim() bool { return r.claimed.CompareAndSwap(false, true) }
func (r *Reply) Release()    { r.claimed.Store(false) }
func (r *Reply) Open() bool  { return !r.claimed.Load() }

// Answer spends a lossy handle on a completed or uncertain write, or on
// expiry. An unstarted attempt may be retried while the session is live.
func (r *Reply) Answer(ctx context.Context, s *messenger.Session, m message.Message, duplicate, expired error) error {
	if !r.Claim() {
		return NotSent(duplicate)
	}
	if cause := s.Err(); cause != nil {
		return fmt.Errorf("%w: %w", expired, NotSent(cause))
	}
	err := s.Deliver(ctx, m)
	var unknown *messenger.OutcomeUnknownError
	if err != nil && !errors.As(err, &unknown) && errors.Is(err, messenger.ErrNotSent) {
		if s.Err() != nil {
			return fmt.Errorf("%w: %w", expired, err)
		}
		r.Release()
	}
	return err
}
