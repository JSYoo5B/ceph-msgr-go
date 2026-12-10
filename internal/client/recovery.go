package client

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Recovery opens fresh lossy sessions. It never replays an outstanding command.
// Reauthentication also renews tickets without sharing mutable CephX state
// with MGR handshakes or imposing deadlines on the old session's requests.
func (c *Core) supervise() {
	defer c.WG.Done()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	backoff := 250 * time.Millisecond
	var nextAttempt time.Time
	for {
		now := time.Now()
		needed, deadline, closed := c.RenewalState(now)
		if closed {
			return
		}
		if needed && !now.Before(nextAttempt) {
			err := c.ConnectMonitor(c.Ctx)
			if err != nil {
				var rejection *cephx.AuthenticationError
				if errors.As(err, &rejection) {
					c.RejectAuthentication(err)
				}
			}
			now = time.Now()
			stillNeeded, _, closed := c.RenewalState(now)
			if closed {
				return
			}
			if err != nil || stillNeeded {
				// Even a successful exchange can return tickets whose renewal
				// time passed during setup. It did not advance the schedule;
				// back off instead of repeatedly reconnecting without waiting.
				nextAttempt = now.Add(backoff)
				backoff *= 2
				if backoff > 5*time.Second {
					backoff = 5 * time.Second
				}
			} else {
				backoff = 250 * time.Millisecond
				nextAttempt = time.Time{}
			}
			continue
		}
		if needed {
			deadline = nextAttempt
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(max(time.Until(deadline), 0))
		select {
		case <-c.Wake:
		case <-timer.C:
		case <-c.Ctx.Done():
			return
		}
	}
}

// RenewalState reports whether the MON session must be recovered or a
// ticket renewed now, the next renewal deadline, and whether the core closed.
func (c *Core) RenewalState(now time.Time) (needed bool, deadline time.Time, closed bool) {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if c.Closed {
		return false, time.Time{}, true
	}
	needed = !c.MonReady || c.Mon == nil || c.Mon.Err() != nil
	for service := uint32(1); service <= ceph.EntityTypeAuth; service <<= 1 {
		if c.Auth.Services()&service == 0 {
			continue
		}
		ticket, ok := c.Auth.Tickets[service]
		if !ok || !now.Before(ticket.RenewAfter) {
			needed = true
		}
		if deadline.IsZero() || ticket.RenewAfter.Before(deadline) {
			deadline = ticket.RenewAfter
		}
	}
	return needed, deadline, false
}

// RejectAuthentication records an explicit MON authentication rejection: it
// ends every registered watch with err, drops readiness and the MGR session,
// and fails every attached session with err, which keeps uncertainty for
// started requests. Calls then return err until a later recovery succeeds.
func (c *Core) RejectAuthentication(err error) {
	// A prior MON protocol failure can be published while custom connection
	// cleanup still delays a watch's worker/onClose. Each kind inspects that
	// source outside Mu before the later authentication refusal is recorded.
	for _, h := range c.registered() {
		if h.SettleSources != nil {
			h.SettleSources()
		}
	}
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		return
	}
	var after []func()
	for _, h := range c.registered() {
		if h.AuthRejectedLocked != nil {
			if f := h.AuthRejectedLocked(err); f != nil {
				after = append(after, f)
			}
		}
	}
	c.AuthErr = err
	c.MonReady = false
	c.Mgr = nil
	all := make([]*messenger.Session, 0, len(c.Sessions))
	for s := range c.Sessions {
		// Close admission before publishing the rejection. A caller that
		// resolved a previous session must not start a new command on it.
		s.Retire()
		all = append(all, s)
	}
	c.Signal()
	c.Mu.Unlock()
	for _, f := range after {
		f()
	}
	for _, s := range all {
		// Session.Fail preserves uncertainty for requests whose transmission
		// started, while keeping the explicit authentication cause available.
		s.Fail(err)
	}
}

// RetireMonitor stops admitting calls on a replaced MON session s and fails
// it once its admitted calls finish or ConnectTimeout passes.
func (c *Core) RetireMonitor(s *messenger.Session) {
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		s.Fail(messenger.ErrClosed)
		return
	}
	s.Retire()
	c.WG.Add(1)
	c.Mu.Unlock()
	go func() {
		defer c.WG.Done()
		ctx, cancel := context.WithTimeout(c.Ctx, c.Config.ConnectTimeout)
		defer cancel()
		s.WaitIdle(ctx)
		s.Fail(messenger.ErrRetired)
	}()
}
