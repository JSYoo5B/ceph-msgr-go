package mds

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

var (
	// ErrDisabled indicates that the MDS communication requires EnableMDS.
	ErrDisabled = errors.New("ceph: MDS communication requires EnableMDS")
	// ErrConnectionLimit reports that the MDS connection limit was reached.
	ErrConnectionLimit = errors.New("ceph: MDS connection limit reached")
	// ErrTargetChanged indicates that the MDS filesystem/rank already has a different connection target.
	ErrTargetChanged = errors.New("ceph: MDS filesystem/rank already has a different connection target")
	// ErrIdentityChanged indicates that the MDS connection belongs to an earlier client identity.
	ErrIdentityChanged = errors.New("ceph: MDS connection belongs to an earlier client identity")
	// ErrAddressInUse refuses a second connection to one MDS address
	// under another filesystem label. Every MDS connection of a client
	// presents the client's one address (State.AddressNonce), and the MDS
	// registers stateful client connections by that address, so a second
	// one would replace and reset the first.
	ErrAddressInUse = errors.New("ceph: one client connection per MDS address")
)

// Target is supplied by the caller's routing layer. FilesystemID is local
// routing metadata only: neither Messenger identification nor the MDS service
// authorizer authenticates an FSCID. Rank is the active nonnegative MDS rank,
// including rank zero, not a daemon GID. Address is a numeric v2 IP:port with an
// explicit /nonce suffix (including /0); an optional v2: prefix is accepted.
// IPv6 is bracketed and address zones are unsupported. No discovery occurs.
type Target struct {
	FilesystemID int32
	Rank         int32
	Address      string
}

type mdsTargetKey struct{ filesystemID, rank int32 }

// Connection owns one explicitly targeted Messenger session to one MDS
// address, opened by a fresh identification. It opens no CephFS session. A
// command may make the server mark this transport disposable/lossy; immediate
// remote closure is not promised.
//
// Without EnableCephFS the session is lossy: it has exactly one transport and
// any transport end fails the handle. With EnableCephFS it is a lossless
// client, as native clients use for MDS: a transport fault that is not a
// protocol, CRC, limit or authentication error replaces the transport at the
// same address and resumes the Messenger session (SESSION_RECONNECT, counted
// by Resumes) within a 30 s episode. A resume keeps the handle, its CephFS
// session, message order and pending requests; it re-authenticates with the
// current MDS ticket of the unchanged GlobalID and is not a CephFS reconnect.
// A failed resume, a peer SESSION_RESET (as an MDS restart answers) or a
// changed GlobalID fails the handle.
//
// A failed handle stays terminal and is never reconnected or replaced. A new
// MDS incarnation is another address: it needs a new handle, and reattaching
// a Lost CephFS session to it is the explicit ReconnectSession. Close releases
// its cached slot and waits for setup/transport cleanup. control.Client.Close also
// owns its lifetime.
type Connection struct {
	client    *clientRef
	target    Target
	address   ceph.Address
	ctx       context.Context
	cancel    context.CancelFunc
	setupDone chan struct{}
	closeOnce sync.Once
	// client.mu guards setupErr, session publication, cephfs and closed.
	setupErr                       error
	session                        *messenger.Session
	cephfs                         *Session
	resumes                        atomic.Uint64
	closed                         bool
	features, globalID, generation uint64
}

// Open requires EnableMDS selected before control.Dial. ctx governs only setup and
// waiting for a concurrent setup. The returned handle lives until Close,
// client shutdown or terminal transport failure. One handle is shared for each
// (FilesystemID,Rank) and exact decoded address, preserving address family and
// nonce. A different address requires closing the old handle first.
func Open(ctx context.Context, owner *control.Client, target Target) (*Connection, error) {
	c := refOf(owner)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if !c.options.EnableMDS {
		return nil, ErrDisabled
	}
	_, address, err := connect.SeedAddress(target.Address)
	if err != nil || target.FilesystemID < 0 || target.Rank < 0 || !strings.Contains(target.Address, "/") || !address.Endpoint.IsValid() || address.Endpoint.Addr().IsUnspecified() {
		return nil, errors.New("ceph: MDS target requires nonnegative filesystem/rank and a numeric v2 address with explicit nonce")
	}
	key := mdsTargetKey{target.FilesystemID, target.Rank}
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		return nil, messenger.ErrClosed
	}
	if c.mdsConns().unresolved[address] {
		c.core.Mu.Unlock()
		return nil, ErrSessionActive
	}
	for other, held := range c.mdsConns().conns.All() {
		// A new connection with this GlobalID would take over the MDS's
		// remote session, which only the session's own handle may use.
		if other != key && held.address == address && held.cephfs != nil {
			c.core.Mu.Unlock()
			return nil, ErrSessionActive
		}
		// Every MDS connection presents the client's one address; the MDS
		// registers stateful connections by it, so a second one would
		// replace (and reset) the first.
		if other != key && held.address == address {
			c.core.Mu.Unlock()
			return nil, ErrAddressInUse
		}
	}
	if held := c.mdsConns().conns.Get(key); held != nil {
		if held.address != address {
			c.core.Mu.Unlock()
			return nil, ErrTargetChanged
		}
		c.core.Mu.Unlock()
		select {
		case <-held.setupDone:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.core.Ctx.Done():
			return nil, messenger.ErrClosed
		}
		c.core.Mu.Lock()
		defer c.core.Mu.Unlock()
		if held.setupErr != nil {
			return nil, held.setupErr
		}
		if c.core.Closed || held.closed {
			return nil, messenger.ErrClosed
		}
		if err := held.session.Err(); err != nil {
			return nil, err
		}
		return held, nil
	}
	if c.mdsConns().conns.Len() >= c.options.MaxMDSConnections {
		c.core.Mu.Unlock()
		return nil, ErrConnectionLimit
	}
	generation, ok := c.mdsConns().conns.NextGeneration()
	if !ok {
		c.core.Mu.Unlock()
		return nil, errors.New("ceph: MDS connection generations exhausted")
	}
	base, cancel := context.WithCancel(c.core.Ctx)
	m := &Connection{client: c, target: target, address: address, ctx: base, cancel: cancel, setupDone: make(chan struct{}), generation: generation}
	c.mdsConns().conns.Put(key, m)
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	defer c.core.WG.Done()
	operation, stopOperation := context.WithCancel(ctx)
	stop := context.AfterFunc(base, stopOperation)
	defer func() { stop(); stopOperation() }()
	err = m.open(operation)
	c.core.Mu.Lock()
	if err == nil && (c.core.Closed || m.closed) {
		err = messenger.ErrClosed
	}
	m.setupErr = err
	s := m.session
	c.core.Mu.Unlock()
	if err != nil {
		cancel()
		if s != nil {
			s.Fail(err)
			s.Wait()
		}
		// Keep the slot reserved until cleanup completes; concurrent callers must
		// not bypass the configured setup/connection bound during a failed close.
		c.core.Mu.Lock()
		c.mdsConns().conns.Release(key, m)
		close(m.setupDone)
		c.core.Mu.Unlock()
		return nil, c.core.NamedMonitorError(err)
	}
	c.core.Mu.Lock()
	close(m.setupDone)
	c.core.Mu.Unlock()
	return m, nil
}

func (m *Connection) open(ctx context.Context) error {
	c := m.client
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := c.core.Monitor(ctx); err != nil {
			return err
		}
		c.core.Mu.Lock()
		auth, changed := c.core.Auth, c.core.Changed
		c.core.Mu.Unlock()
		authorizer, err := auth.Authorizer(ceph.EntityTypeMDS)
		if errors.Is(err, cephx.ErrTicket) {
			c.core.WakeMonitor()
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
		linked, release := c.core.LinkedContext(ctx)
		tr, err := c.openFreshMDS(linked, m.address, m.target.Rank, policy.ServiceAuth{Authorizer: authorizer})
		release()
		if err != nil {
			return err
		}
		if tr.GlobalID != auth.GlobalID {
			_ = tr.Conn.Close()
			return fmt.Errorf("%w: MDS authenticated a different client identity", transport.ErrAuthentication)
		}
		config := c.core.SessionConfig()
		config.NextTransaction = c.nextMDSTransaction
		if c.options.EnableCephFS {
			// The CephFS profile is a lossless client, as native clients use
			// for MDS: transport faults resume the Messenger session.
			config.Resume = m.resumeTransport
			config.OnResume = func() { m.resumes.Add(1) }
		}
		config.OnMessage = m.dispatchMDSMessage
		config.OnClose = m.mdsTransportEnded
		s := messenger.New(tr, config)
		c.core.Mu.Lock()
		stale := c.core.Closed || m.closed || c.core.AuthErr != nil || c.core.Auth.GlobalID != auth.GlobalID
		if !stale {
			m.session, m.features, m.globalID = s, tr.Features, auth.GlobalID
			stale = !c.core.Attach(s)
		}
		c.core.Mu.Unlock()
		if stale {
			s.Fail(messenger.ErrClosed)
			s.Wait()
			return messenger.ErrClosed
		}
		return nil
	}
}

func (c *clientRef) nextMDSTransaction() (uint64, error) {
	for {
		previous := c.mdsConns().next.Load()
		if previous == ^uint64(0) {
			return 0, errors.New("ceph: MDS transaction IDs exhausted")
		}
		if c.mdsConns().next.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// Done closes when this handle's Messenger session becomes terminal. Without
// EnableCephFS that is the end of its one transport. With EnableCephFS a
// transport fault that resumes does not close it; only a failed resume or a
// terminal fault does. Done never reopens.
func (m *Connection) Done() <-chan struct{} { return m.session.Done() }

// Close ends this handle, fails its session with messenger.ErrClosed and waits for setup
// and transport cleanup. A request whose transmission had started returns an
// messenger.OutcomeUnknownError. It is idempotent and always returns nil.
func (m *Connection) Close() error {
	m.closeOnce.Do(func() {
		c := m.client
		c.core.Mu.Lock()
		m.closed = true
		c.core.Mu.Unlock()
		m.cancel()
		<-m.setupDone
		c.core.Mu.Lock()
		s := m.session
		c.core.Mu.Unlock()
		if s != nil {
			s.Fail(messenger.ErrClosed)
			s.Wait()
		}
		c.core.Mu.Lock()
		key := mdsTargetKey{m.target.FilesystemID, m.target.Rank}
		c.mdsConns().conns.Release(key, m)
		c.core.Mu.Unlock()
	})
	return nil
}

func (m *Connection) operationError(err error) error {
	if m.ctx.Err() == nil || !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
		return err
	}
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, messenger.ErrClosed)}
	}
	return errors.Join(err, messenger.ErrClosed)
}

// resumeTransport authenticates a new connection to the same MDS address and
// resumes the stateful Messenger session. The client GlobalID must be
// unchanged; an expired ticket waits for renewal within ctx.
func (m *Connection) resumeTransport(ctx context.Context, state messenger.ResumeState) (*messenger.Transport, error) {
	c := m.client
	for {
		c.core.Mu.Lock()
		auth, changed, closed := c.core.Auth, c.core.Changed, c.core.Closed || m.closed
		c.core.Mu.Unlock()
		if closed {
			return nil, messenger.ErrClosed
		}
		if auth.GlobalID != state.GlobalID {
			return nil, fmt.Errorf("%w: %w", transport.ErrAuthentication, ErrIdentityChanged)
		}
		authorizer, err := auth.Authorizer(ceph.EntityTypeMDS)
		if errors.Is(err, cephx.ErrTicket) {
			c.core.WakeMonitor()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %w", transport.ErrAuthentication, err)
		}
		linked, release := c.core.LinkedContext(ctx)
		t, err := c.resumeCephFS(linked, m.address, policy.ServiceAuth{Authorizer: authorizer}, state)
		release()
		return t, err
	}
}

// Resumes counts Messenger session resumes after transport faults (CephFS
// profile only). A resume preserves message order and pending requests; it
// is neither a CephFS reconnect nor an application replay.
func (m *Connection) Resumes() uint64 { return m.resumes.Load() }
