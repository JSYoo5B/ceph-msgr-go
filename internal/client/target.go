package client

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TargetState refers to the setup and shutdown fields of a role-owned handle.
// Core.Mu protects Err, Closed and Session. Done closes after setup or failed cleanup.
type TargetState struct {
	Address ceph.Address
	Done    chan struct{}
	Err     *error
	Closed  *bool
	Session **messenger.Session
	Once    *sync.Once
	Cancel  context.CancelFunc
}

// TargetOptions supplies the address policy and transport setup for one role.
// Validate and Create run under Core.Mu. Setup may block and runs outside it.
type TargetOptions[T any] struct {
	Address        ceph.Address
	Max            int
	Changed, Limit error
	Validate       func() error
	Create         func(context.Context, context.CancelFunc, uint64) *T
	State          func(*T) TargetState
	Setup          func(context.Context, *T) error
}

// Only setup waiters see this marker. The owner receives its original error.
var errSetupOwnerCanceled = errors.New("ceph: target setup owner canceled")

// The handshake uses the earlier of the caller and endpoint deadlines.
// The socket can time out before the caller's context timer has fired.
func setupOwnerEnded(ctx context.Context, err error) bool {
	if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline) && errors.Is(err, os.ErrDeadlineExceeded)
}

// OpenTarget reserves one slot through setup and any resulting teardown.
// Validation runs under the core lock before looking up a shared handle.
func OpenTarget[K comparable, T any](ctx context.Context, c *Core, r *Registry[K, *T], key K, opt TargetOptions[T]) (*T, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.Mu.Lock()
		if c.Closed {
			c.Mu.Unlock()
			return nil, messenger.ErrClosed
		}
		if opt.Validate != nil {
			if err := opt.Validate(); err != nil {
				c.Mu.Unlock()
				return nil, err
			}
		}
		held := r.Get(key)
		if held == nil {
			break
		}
		state := opt.State(held)
		if state.Address != opt.Address {
			c.Mu.Unlock()
			return nil, opt.Changed
		}
		c.Mu.Unlock()
		select {
		case <-state.Done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.Ctx.Done():
			return nil, messenger.ErrClosed
		}
		c.Mu.Lock()
		if *state.Err == errSetupOwnerCanceled {
			// Failed setup released its slot. Revalidate and compete for it again.
			c.Mu.Unlock()
			continue
		}
		defer c.Mu.Unlock()
		if *state.Err != nil {
			return nil, *state.Err
		}
		if c.Closed || *state.Closed {
			return nil, messenger.ErrClosed
		}
		if err := (*state.Session).Err(); err != nil {
			return nil, err
		}
		return held, nil
	}
	if r.Len() >= opt.Max {
		c.Mu.Unlock()
		return nil, opt.Limit
	}
	generation, ok := r.NextGeneration()
	if !ok {
		c.Mu.Unlock()
		return nil, errors.New("ceph: target connection generations exhausted")
	}
	base, cancel := context.WithCancel(c.Ctx)
	m := opt.Create(base, cancel, generation)
	state := opt.State(m)
	r.Put(key, m)
	c.WG.Add(1)
	c.Mu.Unlock()
	defer c.WG.Done()
	operation, stopOperation := context.WithCancel(ctx)
	stop := context.AfterFunc(base, stopOperation)
	defer func() { stop(); stopOperation() }()
	err := opt.Setup(operation, m)
	c.Mu.Lock()
	if err == nil && (c.Closed || *state.Closed) {
		err = messenger.ErrClosed
	}
	if err == nil {
		close(state.Done)
		c.Mu.Unlock()
		return m, nil
	}
	s := *state.Session
	c.Mu.Unlock()
	ownerEnded := setupOwnerEnded(ctx, err)
	cancel()
	if s != nil {
		s.Fail(err)
		s.Wait()
	}
	// Keep the slot reserved until cleanup completes; concurrent callers must
	// not bypass the configured setup/connection bound during a failed close.
	err = c.NamedMonitorError(err)
	c.Mu.Lock()
	r.Release(key, m)
	*state.Err = err
	// Always let waiters recheck Closed under Mu. Close can publish it
	// before canceling the core context used by NamedMonitorError.
	if ownerEnded {
		*state.Err = errSetupOwnerCanceled
	}
	close(state.Done)
	c.Mu.Unlock()
	return nil, err
}

// CloseTarget cancels setup, waits for teardown and releases the slot once.
func CloseTarget(c *Core, state TargetState, release func()) error {
	state.Once.Do(func() {

		c.Mu.Lock()
		*state.Closed = true
		c.Mu.Unlock()
		state.Cancel()
		<-state.Done
		c.Mu.Lock()
		s := *state.Session
		c.Mu.Unlock()
		if s != nil {
			s.Fail(messenger.ErrClosed)
			s.Wait()
		}
		c.Mu.Lock()
		release()
		c.Mu.Unlock()
	})
	return nil
}

// NextTargetTransaction issues a nonzero TID without wrapping.
func NextTargetTransaction(next *atomic.Uint64) (uint64, error) {
	for {
		previous := next.Load()
		if previous == ^uint64(0) {
			return 0, errors.New("ceph: target transaction IDs exhausted")
		}
		if next.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// ConnectTarget obtains a current ticket and publishes the session only if
// the authenticated identity is still current. The publish callback runs under Mu.
func (c *Core) ConnectTarget(ctx context.Context, state TargetState, role uint32, dial func(context.Context, *cephx.Authorizer) (*messenger.Transport, error), configure func(*messenger.Transport, uint64) (messenger.Config, func(*messenger.Session))) (err error) {
	var refusal serviceRefusal
	defer func() { err = refusal.ended(ctx, err) }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := c.Monitor(ctx); err != nil {
			return err
		}
		c.Mu.Lock()
		auth, changed := c.Auth, c.Changed
		c.Mu.Unlock()
		authorizer, err := auth.Authorizer(role)
		if errors.Is(err, cephx.ErrTicket) {
			c.WakeMonitor()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err != nil {
			return err
		}
		linked, release := c.LinkedContext(ctx)
		tr, err := dial(linked, authorizer)
		release()
		if err != nil {
			if err := c.awaitServiceRefusal(ctx, changed, &refusal, []error{err}); err != nil {
				return err
			}
			continue
		}
		if tr.GlobalID != auth.GlobalID {
			_ = tr.Conn.Close()
			return fmt.Errorf("%w: target authenticated a different client identity", transport.ErrAuthentication)
		}
		config, publish := configure(tr, auth.GlobalID)
		// New can fail synchronously and stale sessions never start. Only
		// Attach starts workers, after publication under Mu.
		published := false
		onClose := config.OnClose
		config.OnClose = func(err error) {
			if published && onClose != nil {
				onClose(err)
			}
		}
		s := messenger.New(tr, config)
		if err := s.Err(); err != nil {
			return err
		}
		c.Mu.Lock()
		switch {
		case c.Closed || *state.Closed:
			err = messenger.ErrClosed
		case c.AuthErr != nil:
			err = c.AuthErr
		case c.Auth.GlobalID != auth.GlobalID:
			// The unpublished transport belongs to the previous identity.
			c.Mu.Unlock()
			s.Fail(messenger.ErrClosed)
			s.Wait()
			continue
		default:
			publish(s)
			published = true
			c.Attach(s)
		}
		c.Mu.Unlock()
		if err != nil {
			s.Fail(err)
			s.Wait()
		}
		return err
	}
}

// TargetError adds the handle shutdown cause to a canceled operation
// without losing the uncertainty of a request whose write started.
func TargetError(owner context.Context, err error) error {
	if owner.Err() == nil || !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
		return err
	}
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, messenger.ErrClosed)}
	}
	return errors.Join(err, messenger.ErrClosed)
}
