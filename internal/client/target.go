package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type TargetState struct {
	Address ceph.Address
	Done    chan struct{}
	Err     *error
	Closed  *bool
	Session **messenger.Session
	Once    *sync.Once
	Cancel  context.CancelFunc
}

// OpenTarget reserves one slot through setup and any resulting teardown.
// Validation runs under the core lock before looking up a shared handle.
func OpenTarget[K comparable, T any](ctx context.Context, c *Core, r *Registry[K, *T], key K, address ceph.Address, max int, changed, limit error, validate func() error, create func(context.Context, context.CancelFunc, uint64) *T, get func(*T) TargetState, setup func(context.Context, *T) error) (*T, error) {
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		return nil, messenger.ErrClosed
	}
	if validate != nil {
		if err := validate(); err != nil {
			c.Mu.Unlock()
			return nil, err
		}
	}
	if held := r.Get(key); held != nil {
		if get(held).Address != address {
			c.Mu.Unlock()
			return nil, changed
		}
		c.Mu.Unlock()
		select {
		case <-get(held).Done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.Ctx.Done():
			return nil, messenger.ErrClosed
		}
		c.Mu.Lock()
		defer c.Mu.Unlock()
		if *get(held).Err != nil {
			return nil, *get(held).Err
		}
		if c.Closed || *get(held).Closed {
			return nil, messenger.ErrClosed
		}
		if err := (*get(held).Session).Err(); err != nil {
			return nil, err
		}
		return held, nil
	}
	if r.Len() >= max {
		c.Mu.Unlock()
		return nil, limit
	}
	generation, ok := r.NextGeneration()
	if !ok {
		c.Mu.Unlock()
		return nil, errors.New("ceph: target connection generations exhausted")
	}
	base, cancel := context.WithCancel(c.Ctx)
	m := create(base, cancel, generation)
	state := get(m)
	r.Put(key, m)
	c.WG.Add(1)
	c.Mu.Unlock()
	defer c.WG.Done()
	operation, stopOperation := context.WithCancel(ctx)
	stop := context.AfterFunc(base, stopOperation)
	defer func() { stop(); stopOperation() }()
	err := setup(operation, m)
	c.Mu.Lock()
	if err == nil && (c.Closed || *state.Closed) {
		err = messenger.ErrClosed
	}
	*state.Err = err
	s := *state.Session
	c.Mu.Unlock()
	if err != nil {
		cancel()
		if s != nil {
			s.Fail(err)
			s.Wait()
		}
		// Keep the slot reserved until cleanup completes; concurrent callers must
		// not bypass the configured setup/connection bound during a failed close.
		c.Mu.Lock()
		r.Release(key, m)
		close(state.Done)
		c.Mu.Unlock()
		return nil, c.NamedMonitorError(err)
	}
	c.Mu.Lock()
	close(state.Done)
	c.Mu.Unlock()
	return m, nil
}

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

func (c *Core) ConnectTarget(ctx context.Context, state TargetState, role uint32, dial func(context.Context, *cephx.Authorizer) (*messenger.Transport, error), start func(*messenger.Transport, uint64) (*messenger.Session, func())) error {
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
			return err
		}
		if tr.GlobalID != auth.GlobalID {
			_ = tr.Conn.Close()
			return fmt.Errorf("%w: target authenticated a different client identity", transport.ErrAuthentication)
		}
		s, publish := start(tr, auth.GlobalID)
		c.Mu.Lock()
		stale := c.Closed || *state.Closed || c.AuthErr != nil || c.Auth.GlobalID != auth.GlobalID
		if !stale {
			publish()
			stale = !c.Attach(s)
		}
		c.Mu.Unlock()
		if stale {
			s.Fail(messenger.ErrClosed)
			s.Wait()
			return messenger.ErrClosed
		}
		return nil
	}
}
