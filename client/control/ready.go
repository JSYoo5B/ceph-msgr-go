package control

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// WaitMonReady waits for an authenticated MON session and verified MonMap.
// It submits no management command. Refusal by every MON target ends the
// wait with the collected errors. Cancellation ends only this wait. Success
// describes an observed ready session and does not guarantee a later command succeeds.
func (c *Client) WaitMonReady(ctx context.Context) error {
	return c.waitReady(ctx, false)
}

// WaitMgrReady waits for MON admission, discovers the active MGR and opens an
// authenticated MGR connection when needed, presenting a refused authorizer
// again as MgrCommand does. It submits no management command and does not
// reserve a MaxInFlight command slot. Cancellation only ends this
// wait; the client owns an established connection until Close or replacement.
// An available MGR without an msgr2 endpoint returns ceph/mgr.ErrNoMsgr2Address.
// Success does not guarantee a later command succeeds.
func (c *Client) WaitMgrReady(ctx context.Context) error {
	return c.waitReady(ctx, true)
}

func (c *Client) waitReady(ctx context.Context, mgr bool) error {
	resolve := c.core.Monitor
	if mgr {
		resolve = c.core.Manager
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.core.Ctx.Err() != nil {
			return messenger.ErrClosed
		}
		s, err := resolve(ctx)
		if err != nil {
			return err
		}
		// A resolved session can have been replaced or rejected while setup
		// completed. Recheck admission without replaying any command.
		c.core.Mu.Lock()
		closed, authErr := c.core.Closed, c.core.AuthErr
		ready := c.core.MonReady && c.core.Mon != nil && c.core.Mon.Err() == nil
		if mgr {
			ready = ready && c.core.Mgr == s && s.Err() == nil
		} else {
			ready = ready && c.core.Mon == s
		}
		c.core.Mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if closed {
			return messenger.ErrClosed
		}
		if authErr != nil {
			return authErr
		}
		if ready {
			return nil
		}
	}
}
