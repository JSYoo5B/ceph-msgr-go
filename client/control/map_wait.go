package control

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// WaitMonMap waits for a last authenticated MonMap epoch strictly newer than
// afterEpoch. Zero accepts any existing nonzero epoch. It returns an independent
// snapshot of the latest observed map, which may skip intermediate epochs and
// does not promise a ready peer. Cancellation ends only this wait; Close returns
// messenger.ErrClosed, and an explicit authentication rejection is returned immediately.
// It sends no command or subscription and waits through transient MON recovery.
func (c *Client) WaitMonMap(ctx context.Context, afterEpoch uint32) (MonitorState, error) {
	state, err := c.waitMap(ctx, afterEpoch, false)
	return state.Monitor, err
}

// WaitMgrMap waits for a last authenticated MgrMap epoch strictly newer than
// afterEpoch. Zero accepts any existing nonzero epoch. The independent snapshot
// describes advertised state, not peer readiness. It opens no MGR connection and
// sends no command or subscription. Cancellation, Close, authentication rejection
// and transient MON recovery follow the same rules as WaitMonMap.
func (c *Client) WaitMgrMap(ctx context.Context, afterEpoch uint32) (ManagerState, error) {
	state, err := c.waitMap(ctx, afterEpoch, true)
	return state.Manager, err
}

func (c *Client) waitMap(ctx context.Context, afterEpoch uint32, mgr bool) (State, error) {
	for {
		if err := ctx.Err(); err != nil {
			return State{}, err
		}
		if c.core.Ctx.Err() != nil {
			return State{}, messenger.ErrClosed
		}
		c.core.Mu.Lock()
		closed, authErr, changed := c.core.Closed, c.core.AuthErr, c.core.Changed
		epoch := c.core.MonMap.Epoch
		if mgr {
			epoch = c.core.MgrMap.Epoch
		}
		c.core.Mu.Unlock()
		if err := mapWaitError(ctx, closed, authErr); err != nil {
			return State{}, err
		}
		if epoch > afterEpoch {
			return c.mapWaitSnapshot(ctx, mgr)
		}
		// Capture changed with the epoch check so a map published before this
		// select closes the captured channel instead of losing the wakeup.
		select {
		case <-changed:
		case <-ctx.Done():
		case <-c.core.Ctx.Done():
		}
	}
}

// The snapshot owns the returned collections. Recheck termination after
// copying, as admission or Close can change after the epoch sample.
func (c *Client) mapWaitSnapshot(ctx context.Context, mgr bool) (State, error) {
	state := c.snapshot(!mgr, mgr)
	c.core.Mu.Lock()
	closed, authErr := c.core.Closed, c.core.AuthErr
	c.core.Mu.Unlock()
	if err := mapWaitError(ctx, closed, authErr); err != nil {
		return State{}, err
	}
	return state, nil
}

// Both the epoch sample and the copied snapshot must pass the same
// termination checks. Sample the caller's context outside the client lock.
func mapWaitError(ctx context.Context, closed bool, authErr error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if closed {
		return messenger.ErrClosed
	}
	return authErr
}
