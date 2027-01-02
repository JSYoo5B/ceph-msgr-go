package client

import (
	"context"
	"errors"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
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
	select {
	case c.MgrGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.Ctx.Done():
		return nil, messenger.ErrClosed
	}
	setupErr := c.BeginSetup()
	defer func() {
		<-c.MgrGate
		if setupErr == nil {
			c.WG.Done()
		}
	}()
	if setupErr != nil {
		return nil, setupErr
	}
	var refusal serviceRefusal
	defer func() { err = refusal.ended(ctx, err) }()
	for {
		session, err := c.tryManager(ctx, binding, h, &refusal)
		if session != nil || err != nil {
			return session, err
		}
	}
}

// tryManager uses one map and ticket snapshot. A nil session without an
// error asks openManager to select again before sending any command.
func (c *Core) tryManager(ctx context.Context, binding *ManagerBinding, h *ManagerHooks, refusal *serviceRefusal) (*messenger.Session, error) {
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
		return nil, c.waitManagerChange(ctx, changed)
	}
	if len(mapSnapshot.Addresses) == 0 {
		return nil, cephmgr.ErrNoMsgr2Address
	}
	authorizer, err := auth.Authorizer(ceph.EntityTypeMgr)
	if errors.Is(err, cephx.ErrTicket) {
		// No command or MGR handshake has started. Let the coordinator
		// obtain a current ticket and keep waiting under this context.
		c.WakeMonitor()
		return nil, c.waitManagerChange(ctx, changed)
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
		transport, err := c.dialManager(ctx, selected, mapSnapshot, address, auth, authorizer)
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
				return nil, nil
			}
			failures = append(failures, err)
			continue
		}
		return c.attachManager(transport, selected, h)
	}
	return nil, c.awaitServiceRefusal(ctx, changed, refusal, failures)
}

func (c *Core) waitManagerChange(ctx context.Context, changed <-chan struct{}) error {
	select {
	case <-changed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.Ctx.Done():
		return messenger.ErrClosed
	}
}

func (c *Core) dialManager(ctx context.Context, selected ManagerBinding, mapSnapshot cephmaps.Mgr, address ceph.Address, auth *cephx.Client, authorizer *cephx.Authorizer) (*messenger.Transport, error) {
	linked, release := c.LinkedContext(ctx)
	defer release()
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
	return transport, err
}

func (c *Core) attachManager(transport *messenger.Transport, selected ManagerBinding, h *ManagerHooks) (bound *messenger.Session, err error) {
	s, err := c.newManagerSession(transport, selected, h)
	if err != nil {
		return nil, err
	}
	// Until bound, no workers have started and no Close hook may run.
	// A stale selection releases the socket outside Mu before retrying.
	defer func() {
		if bound == nil {
			_ = transport.Conn.Close()
		}
	}()
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if c.Closed || c.AuthErr != nil || !selected.Matches(c.MgrMap, c.Auth.GlobalID) {
		return nil, nil
	}
	if h == nil {
		c.Mgr = s
	} else {
		h.Bind(s, selected)
	}
	c.Attach(s)
	return s, nil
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
	return ManagerBinding{name: m.Name, gid: m.GlobalID, addresses: append([]ceph.Address(nil), m.Addresses...), clientID: clientID}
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
		clientID == b.clientID && (m.Addresses == nil) == (b.addresses == nil) && slices.Equal(m.Addresses, b.addresses)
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
