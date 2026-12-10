package client

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"reflect"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// Manager waits under ctx for MON admission and an available active MGR, and
// returns its session, opening it when needed.
func (c *Core) Manager(ctx context.Context) (*session.Session, error) {
	return c.ManagerFor(ctx, nil)
}

// ManagerFor is Manager for a named tell: a non-nil binding must still match
// the current MgrMap and identity, or it returns Config.ManagerTargetChanged,
// and the session it opens refuses writes once the binding changes.
func (c *Core) ManagerFor(ctx context.Context, binding *ManagerBinding) (*session.Session, error) {
	release, err := c.BeginManagerSetup(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
retryManager:
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := c.Monitor(ctx); err != nil {
			return nil, err
		}
		c.Mu.Lock()
		if binding != nil && !binding.Matches(c.MgrMap, c.Auth.GlobalID) {
			c.Mu.Unlock()
			return nil, c.Config.ManagerTargetChanged
		}
		if c.Mgr != nil && c.Mgr.Err() == nil {
			s := c.Mgr
			c.Mu.Unlock()
			return s, nil
		}
		mapSnapshot, auth, changed := c.MgrMap, c.Auth, c.Changed
		c.Mu.Unlock()
		if !mapSnapshot.Available {
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.Ctx.Done():
				return nil, session.ErrClosed
			}
		}
		authorizer, err := auth.Authorizer(cephx.ServiceMgr)
		if errors.Is(err, cephx.ErrTicket) {
			// No command or MGR handshake has started. Let the coordinator
			// obtain a current ticket and keep waiting under this context.
			c.WakeMonitor()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.Ctx.Done():
				return nil, session.ErrClosed
			}
		}
		if err != nil {
			return nil, err
		}
		var failures []error
		for _, address := range mapSnapshot.Addresses {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			linked, release := c.LinkedContext(ctx)
			var attemptAuth session.Authenticator = session.ServiceAuth{Authorizer: authorizer}
			var finishAttempt func(error)
			if c.AuthTrace != nil && c.AuthTrace.Manager != nil {
				cycle := 0
				if c.AuthTrace.Cycle != nil {
					cycle = int(c.AuthTrace.Cycle.Load())
				}
				attemptAuth, finishAttempt = c.AuthTrace.Manager(cycle, auth, mapSnapshot, address, attemptAuth)
			}
			transport, err := c.Open(linked, connect.DialAddress(address), address, 16, mapSnapshot.GlobalID, attemptAuth)
			if finishAttempt != nil {
				finishAttempt(err)
			}
			release()
			if err != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				c.Mu.Lock()
				stale := c.Closed || c.AuthErr != nil || c.Auth != auth || c.MgrMap.Name != mapSnapshot.Name || c.MgrMap.GlobalID != mapSnapshot.GlobalID || !c.MgrMap.Available || !reflect.DeepEqual(c.MgrMap.Addresses, mapSnapshot.Addresses)
				c.Mu.Unlock()
				if stale {
					// Setup has not submitted an application command. Resolve
					// the current identity/map before returning an obsolete
					// endpoint or authorizer failure.
					continue retryManager
				}
				failures = append(failures, err)
				continue
			}
			var s *session.Session
			config := c.SessionConfig()
			selected := BindManager(mapSnapshot, auth.GlobalID)
			config.BeforeWrite = func(message.Message) error {
				return c.ManagerBeforeWrite(s, selected)
			}
			s = session.New(transport, config, nil, func(error) {
				c.Mu.Lock()
				if c.Mgr == s {
					c.Mgr = nil
					c.Signal()
				}
				c.Mu.Unlock()
			})
			c.Mu.Lock()
			stale := c.Closed || c.AuthErr != nil || c.Auth.GlobalID != auth.GlobalID || c.MgrMap.Name != mapSnapshot.Name || c.MgrMap.GlobalID != mapSnapshot.GlobalID || !c.MgrMap.Available || !reflect.DeepEqual(c.MgrMap.Addresses, mapSnapshot.Addresses)
			if !stale {
				c.Mgr = s
				stale = !c.Attach(s)
			}
			c.Mu.Unlock()
			if stale {
				s.Fail(c.Config.ManagerChanged)
				continue retryManager
			}
			return s, nil
		}
		if len(failures) > 0 {
			return nil, errors.Join(failures...)
		}
	}
}

// BeginManagerSetup serializes command and service connection setup. An
// admitted setup belongs to the client before its session is attached, so
// Close must wait until even a canceled handshake has cleaned up its connection.
// The caller releases exactly once after all setup cleanup has completed.
func (c *Core) BeginManagerSetup(ctx context.Context) (func(), error) {
	select {
	case c.MgrGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.Ctx.Done():
		return nil, session.ErrClosed
	}
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		<-c.MgrGate
		return nil, session.ErrClosed
	}
	c.WG.Add(1)
	c.Mu.Unlock()
	return func() {
		<-c.MgrGate
		c.WG.Done()
	}, nil
}

// ManagerBinding is the active MGR a named tell selected. It is immutable
// once selected. Epoch-only updates do not change the daemon binding, and
// ticket renewal with the same client ID is permitted.
type ManagerBinding struct {
	name      string
	gid       uint64
	addresses []msgr.Address
	clientID  uint64
}

// BindManager binds the active daemon of m for the authenticated clientID.
func BindManager(m maps.Mgr, clientID uint64) ManagerBinding {
	return ManagerBinding{m.Name, m.GlobalID, append([]msgr.Address(nil), m.Addresses...), clientID}
}

// Matches reports whether m still names the bound available active daemon at
// the same address vector, for the same client identity.
func (b ManagerBinding) Matches(m maps.Mgr, clientID uint64) bool {
	return m.Available && m.Name == b.name && m.GlobalID == b.gid &&
		clientID == b.clientID && reflect.DeepEqual(m.Addresses, b.addresses)
}

// ManagerBeforeWrite checks the session's immutable binding at the existing
// single-writer admission boundary. A map can change after this local decision;
// that cannot establish remote non-execution of a started command.
func (c *Core) ManagerBeforeWrite(s *session.Session, b ManagerBinding) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if c.Closed {
		return session.ErrClosed
	}
	if c.AuthErr != nil {
		return c.AuthErr
	}
	if c.Mgr != s || !b.Matches(c.MgrMap, c.Auth.GlobalID) {
		return c.Config.ManagerChanged
	}
	if !c.MonReady || c.Mon == nil || c.Mon.Err() != nil {
		return session.ErrRetired
	}
	return nil
}
