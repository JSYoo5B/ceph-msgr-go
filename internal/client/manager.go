package client

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Manager waits under ctx for MON admission and an available active MGR, and
// returns its session, opening it when needed.
func (c *Core) Manager(ctx context.Context) (*messenger.Session, error) {
	return c.ManagerFor(ctx, nil)
}

// ManagerFor is Manager for a named tell: a non-nil binding must still match
// the current MgrMap and identity, or it returns Config.ManagerTargetChanged,
// and the session it opens refuses writes once the binding changes.
func (c *Core) ManagerFor(ctx context.Context, binding *ManagerBinding) (*messenger.Session, error) {
	return c.openManager(ctx, binding, nil)
}

// ManagerHooks supplies the callbacks of a dedicated MGR session.
// Bind runs under Mu before any callback can observe the session.
type ManagerHooks struct {
	Bind        func(*messenger.Session, ManagerBinding)
	Message     func(message.Message) error
	Close       func(error)
	BeforeWrite func(ManagerBinding) error
}

// OpenManager opens a dedicated session without replacing the command session.
func (c *Core) OpenManager(ctx context.Context, h ManagerHooks) error {
	_, err := c.openManager(ctx, nil, &h)
	return err
}
func (c *Core) openManager(ctx context.Context, binding *ManagerBinding, h *ManagerHooks) (_ *messenger.Session, err error) {
	release, err := c.BeginManagerSetup(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var refusal ManagerRefusal
	defer func() { err = refusal.Ended(ctx, err) }()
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
		if h == nil && c.Mgr != nil && c.Mgr.Err() == nil {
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
				return nil, messenger.ErrClosed
			}
		}
		authorizer, err := auth.Authorizer(ceph.EntityTypeMgr)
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
				return nil, messenger.ErrClosed
			}
		}
		if err != nil {
			return nil, err
		}
		selected := BindManager(mapSnapshot, auth.GlobalID)
		var failures []error
		for _, address := range mapSnapshot.Addresses {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			linked, release := c.LinkedContext(ctx)
			var attemptAuth messenger.Authenticator = policy.ServiceAuth{Authorizer: authorizer}
			var finishAttempt func(error)
			if c.AuthTrace != nil && c.AuthTrace.Manager != nil {
				cycle := 0
				if c.AuthTrace.Cycle != nil {
					cycle = int(c.AuthTrace.Cycle.Load())
				}
				attemptAuth, finishAttempt = c.AuthTrace.Manager(cycle, auth, mapSnapshot, address, attemptAuth)
			}
			transport, err := c.Open(linked, connect.DialAddress(address), policy.DialOptions{Target: address, Role: uint8(ceph.EntityTypeMgr), PeerID: selected.peerID(), Auth: attemptAuth})
			if finishAttempt != nil {
				finishAttempt(err)
			}
			release()
			if err != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				c.Mu.Lock()
				stale := c.Closed || c.AuthErr != nil || c.Auth != auth || !selected.Matches(c.MgrMap, c.Auth.GlobalID)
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
			s, err := c.newManagerSession(transport, selected, h)
			if err != nil {
				return nil, err
			}
			c.Mu.Lock()
			if c.Closed || c.AuthErr != nil || !selected.Matches(c.MgrMap, c.Auth.GlobalID) {
				c.Mu.Unlock()
				// The unbound session has not started any workers.
				_ = transport.Conn.Close()
				continue retryManager
			}
			if h == nil {
				c.Mgr = s
			} else {
				h.Bind(s, selected)
			}
			c.Attach(s)
			c.Mu.Unlock()
			return s, nil
		}
		if len(failures) > 0 {
			if err := c.AwaitManagerRefusal(ctx, changed, &refusal, failures); err != nil {
				return nil, err
			}
		}
	}
}

// newManagerSession runs outside Mu. New can close the transport and call
// OnClose synchronously on invalid bounds. No binding exists in that case.
// Otherwise callbacks start only after the caller binds and attaches s.
func (c *Core) newManagerSession(tr *messenger.Transport, selected ManagerBinding, h *ManagerHooks) (*messenger.Session, error) {
	var s *messenger.Session
	config := c.SessionConfig()
	if h == nil {
		config.BeforeWrite = func(message.Message) error { return c.ManagerBeforeWrite(s, selected) }
	} else {
		config.BeforeWrite = func(message.Message) error { return h.BeforeWrite(selected) }
		config.OnMessage = h.Message
	}
	config.OnClose = func(err error) {
		if s == nil {
			return
		}
		if h != nil {
			if h.Close != nil {
				h.Close(err)
			}
			return
		}
		c.Mu.Lock()
		defer c.Mu.Unlock()
		if c.Mgr == s {
			c.Mgr = nil
			c.Signal()
		}
	}
	s = messenger.New(tr, config)
	if err := s.Err(); err != nil {
		return nil, err
	}
	return s, nil
}

// ManagerRefusal is the refusal state of one MGR setup across the attempts it
// makes before writing a command: the next backoff and the last refusal.
type ManagerRefusal struct {
	backoff time.Duration
	last    error
}

// Ended returns err joined with the last refusal when err is the end of ctx,
// so a setup that ends while it presents a refused authorizer again returns
// both causes, wherever in the next attempt the context ended.
func (r *ManagerRefusal) Ended(ctx context.Context, err error) error {
	if err == nil || r.last == nil || ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
		return err
	}
	return errors.Join(err, r.last)
}

// AwaitManagerRefusal decides what an MGR setup does after every address of
// one MgrMap snapshot failed without writing a command; failures holds one
// failure per address. Only a snapshot in which the MGR refused the
// authorizer at every address is waited out: a stock MGR verifies authorizers
// with rotating service secrets it fetches from the MON, so right after a MON
// election it refuses a ticket sealed under a secret it has not fetched yet,
// and a stock client's messenger presents the authorizer again. The setup
// keeps that session-establishment behavior: it records the refusal, pauses
// for backoff (or until a client change) and returns nil, so the caller
// resolves MON admission, the MgrMap and tickets again; a genuine MON
// rejection then ends the setup through Monitor. If any address failed
// otherwise, the joined failures are returned unchanged. The end of ctx is
// returned as is; the caller joins the last refusal with ManagerRefusal.Ended.
func (c *Core) AwaitManagerRefusal(ctx context.Context, changed <-chan struct{}, refusal *ManagerRefusal, failures []error) error {
	failed := errors.Join(failures...)
	for _, err := range failures {
		var refused *ceph.AuthenticationError
		if !errors.As(err, &refused) {
			return failed
		}
	}
	refusal.last = failed
	if refusal.backoff <= 0 {
		refusal.backoff = managerRefusalInitialBackoff
	}
	timer := time.NewTimer(refusal.backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-changed:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.Ctx.Done():
		return messenger.ErrClosed
	}
	refusal.backoff = min(2*refusal.backoff, managerRefusalMaxBackoff)
	return nil
}

// A stock client's messenger retries a connection whose authentication the
// MGR refused, from ms_initial_backoff (0.2 s) doubling to ms_max_backoff
// (15 s): ProtocolV2::handle_auth_bad_method faults the connection while it is
// still connecting, and ProtocolV2::_fault reconnects a connecting lossy
// connection with that backoff instead of resetting it
// (ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc,
// ceph/ceph/blob/v20.2.4/src/common/options/global.yaml.in).
const (
	managerRefusalInitialBackoff = 200 * time.Millisecond
	managerRefusalMaxBackoff     = 15 * time.Second
)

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
		return nil, messenger.ErrClosed
	}
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		<-c.MgrGate
		return nil, messenger.ErrClosed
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
	addresses []ceph.Address
	clientID  uint64
}

// BindManager binds the active daemon of m for the authenticated clientID.
func BindManager(m cephmaps.Mgr, clientID uint64) ManagerBinding {
	return ManagerBinding{m.Name, m.GlobalID, append([]ceph.Address(nil), m.Addresses...), clientID}
}

// A zero MGR GID supplies no numeric identity to check.
func (b ManagerBinding) peerID() *uint64 {
	if b.gid == 0 {
		return nil
	}
	return policy.PeerID(b.gid)
}

// Matches reports whether m still names the bound available active daemon at
// the same address vector, for the same client identity.
func (b ManagerBinding) Matches(m cephmaps.Mgr, clientID uint64) bool {
	return m.Available && m.Name == b.name && m.GlobalID == b.gid &&
		clientID == b.clientID && reflect.DeepEqual(m.Addresses, b.addresses)
}

// ManagerBeforeWrite checks the session's immutable binding at the existing
// single-writer admission boundary. A nil session denotes a dedicated binding. A map can change after this local decision;
// that cannot establish remote non-execution of a started command.
func (c *Core) ManagerBeforeWrite(s *messenger.Session, b ManagerBinding) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if c.Closed {
		return messenger.ErrClosed
	}
	if c.AuthErr != nil {
		return c.AuthErr
	}
	if (s != nil && c.Mgr != s) || !b.Matches(c.MgrMap, c.Auth.GlobalID) {
		return c.Config.ManagerChanged
	}
	// Only a command Call can retry ErrRetired. Dedicated service controls
	// are queued without a delivery waiter and keep using their bound MGR
	// across a MON recovery until the binding or authentication changes.
	if s != nil && (!c.MonReady || c.Mon == nil || c.Mon.Err() != nil) {
		return messenger.ErrRetired
	}
	return nil
}
