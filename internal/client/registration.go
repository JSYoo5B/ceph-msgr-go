package client

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Registration follows the admitted MON for one watch. PrepareLocked snapshots
// its cursor or identity under Core.Mu. Send and cancellation run unlocked.
// Source may be reset for re-registration while Observed retains attribution.
type Registration[T any] struct {
	Core             *Core
	Terminal         *error
	Source, Observed **messenger.Session
	ActiveLocked     func() bool
	StopLocked       func(error) bool
	Stop             func(error)
	Cancel           context.CancelFunc
	PrepareLocked    func(*messenger.Session) (T, error)
	Send             func(context.Context, *messenger.Session, T) error
}

// FailSourceLocked attributes a MON failure only to the watch registered
// on that source. The caller holds Core.Mu and cancels after unlocking.
func (w Registration[T]) FailSourceLocked(source *messenger.Session, err error) bool {
	return w.Core.Mon == source && *w.Observed == source && w.ActiveLocked() && w.StopLocked(err)
}

// PreserveFailure checks the last registered session before local shutdown.
// Custom errors and session cleanup can call back into the client.
func (w Registration[T]) PreserveFailure() {
	w.Core.Mu.Lock()
	source := *w.Observed
	w.Core.Mu.Unlock()
	if source != nil {
		if err := source.Err(); FatalSessionError(err) {
			w.FailCurrent(source, err)
		}
	}
}

// FailCurrent records a fatal error only while the watch owns that source.
func (w Registration[T]) FailCurrent(source *messenger.Session, err error) bool {
	c := w.Core
	c.Mu.Lock()
	current := *w.Terminal == nil && !c.Closed && c.AuthErr == nil && w.FailSourceLocked(source, err)
	c.Mu.Unlock()
	if current {
		w.Cancel()
	}
	return current
}

// Run registers until cancellation or terminal failure. The caller owns
// worker accounting and closes the watch's done channel after Run returns.
func (w Registration[T]) Run(ctx context.Context) {
	c := w.Core
	for {
		if err := ctx.Err(); err != nil {
			w.Stop(err)
			return
		}

		c.Mu.Lock()
		terminal, closed, authErr := *w.Terminal, c.Closed, c.AuthErr
		mon, ready, changed := c.Mon, c.MonReady, c.Changed
		previous := *w.Observed
		if mon != previous || !ready {
			*w.Source = nil
		}
		c.Mu.Unlock()
		if terminal != nil {
			return
		}
		if closed {
			w.Stop(messenger.ErrClosed)
			return
		}
		if authErr != nil {
			w.Stop(authErr)
			return
		}
		if previous != nil && previous == mon && FatalSessionError(previous.Err()) {
			if w.FailCurrent(previous, previous.Err()) {
				return
			}
			continue
		}
		if mon != nil && ready && mon.Err() == nil {
			c.Mu.Lock()
			register := *w.Terminal == nil && w.ActiveLocked() && c.Mon == mon && c.MonReady && !c.Closed && c.AuthErr == nil && *w.Source != mon
			var value T
			var localErr error
			if register {
				value, localErr = w.PrepareLocked(mon)
				if localErr == nil {
					*w.Source, *w.Observed = mon, mon
				} else {
					w.StopLocked(localErr)
				}
			}
			c.Mu.Unlock()
			if localErr != nil {
				w.Cancel()
				return
			}
			if register {
				if err := w.Send(ctx, mon, value); err != nil {
					if watchErr := ctx.Err(); watchErr != nil {
						w.Stop(watchErr)
						return
					}
					if FatalSessionError(err) {
						if w.FailCurrent(mon, err) {
							return
						}
						continue
					}
					c.WakeMonitor()
				}
			}
		}
		var monDone <-chan struct{}
		if mon != nil {
			monDone = mon.Done()
		}
		select {
		case <-changed:
		case <-monDone:
			if (ready || previous == mon) && FatalSessionError(mon.Err()) {
				if w.FailCurrent(mon, mon.Err()) {
					return
				}
			}
			select {
			case <-changed:
			case <-ctx.Done():
			case <-c.Ctx.Done():
			}
		case <-ctx.Done():
		case <-c.Ctx.Done():
		}
	}
}

// StartWatch publishes a watch and owns its worker under the same lock
// as rejection and shutdown. A failed registration has no worker.
func (c *Core) StartWatch(cancel context.CancelFunc, registerLocked func() error, run func()) error {
	c.Mu.Lock()
	var err error
	switch {
	case c.Closed || c.Ctx.Err() != nil:
		err = messenger.ErrClosed
	case c.AuthErr != nil:
		err = c.AuthErr
	default:
		err = registerLocked()
	}
	if err == nil {
		c.WG.Add(1)
	}
	c.Mu.Unlock()
	if err != nil {
		cancel()
		return err
	}
	go run()
	return nil
}

// StopWatchLocked records the first cause and frees only this watch's slot.
// Queued items remain available and cancellation runs after unlocking.
func StopWatchLocked[W, T any](slot **W, watch *W, queue *Queue[T], terminal *error, source, observed **messenger.Session, err error) bool {
	if *terminal != nil {
		return false
	}
	*terminal, *source, *observed = err, nil, nil
	if *slot == watch {
		*slot = nil
	}
	queue.Wake()
	return true
}

// End preserves a concurrent source failure before local cancellation.
func (w Registration[T]) End(err error) {
	w.PreserveFailure()
	w.Core.Mu.Lock()
	w.StopLocked(err)
	w.Core.Mu.Unlock()
	w.Cancel()
}
