package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"

	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

var (
	// ErrDisabled means the required MDS or map option was disabled.
	ErrDisabled = errors.New("ceph: required MDS option is disabled")
	// ErrConnectionLimit means all MDS slots are occupied.
	ErrConnectionLimit = errors.New("ceph: MDS connection limit reached")
	// ErrTargetChanged rejects a new address for a bound rank or standby GID.
	ErrTargetChanged = errors.New("ceph: MDS filesystem/rank already has a different connection target")
	// ErrIdentityChanged signals a changed client GlobalID.
	ErrIdentityChanged = errors.New("ceph: MDS connection belongs to an earlier client identity")
	// ErrAddressInUse refuses a second connection to one MDS address
	// including a one-shot standby command. Every MDS connection of a client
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
// IPv6 is bracketed and address zones are unsupported. Stateful MDS
// identity requires a specified IP and explicit nonce even for rank zero. No discovery occurs.
type Target struct {
	FilesystemID int32
	Rank         int32
	Address      string
}

type mdsTargetKey struct {
	filesystemID, rank int32
	standbyGID         uint64
}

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
	client     *clientRef
	target     Target
	standbyGID uint64
	address    ceph.Address
	ctx        context.Context
	cancel     context.CancelFunc
	setupDone  chan struct{}
	closeOnce  sync.Once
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
// nonce. ErrTargetChanged requires closing the old handle first. ErrAddressInUse
// and ErrSessionActive protect occupied addresses. ErrConnectionLimit means
// the configured slots are full. ErrDisabled means EnableMDS was omitted.
// While the MON admits the client, Open retries a refused service
// authorizer with backoff. Bound ctx to limit this wait. If ctx ends
// during retry, the error includes the last refusal.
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
	return c.openTarget(ctx, &Connection{client: c, target: target, address: address})
}

func (m *Connection) registryKey() mdsTargetKey {
	if m.standbyGID != 0 {
		return mdsTargetKey{standbyGID: m.standbyGID}
	}
	return mdsTargetKey{filesystemID: m.target.FilesystemID, rank: m.target.Rank}
}

func (c *clientRef) openTarget(ctx context.Context, candidate *Connection) (*Connection, error) {
	key, address := candidate.registryKey(), candidate.address
	return client.OpenTarget(ctx, c.core, &c.mdsConns().conns, key, client.TargetOptions[Connection]{Address: address, Max: c.options.MaxMDSConnections, Changed: ErrTargetChanged, Limit: ErrConnectionLimit,
		Validate: func() error {
			if c.mdsConns().unresolved[address] {
				return ErrSessionActive
			}
			for other, held := range c.mdsConns().conns.All() {
				// A new connection with this GlobalID would take over the MDS's
				// remote session, which only the session's own handle may use.
				if other != key && held.address == address && held.cephfs != nil {
					return ErrSessionActive
				}
				// Every MDS connection presents the client's one address; the MDS
				// registers stateful connections by it, so a second one would
				// replace (and reset) the first.
				if held.address == address && (other != key || key.standbyGID != 0) {
					return ErrAddressInUse
				}
			}
			return nil
		},
		Create: func(base context.Context, cancel context.CancelFunc, generation uint64) *Connection {
			candidate.ctx, candidate.cancel = base, cancel
			candidate.setupDone = make(chan struct{})
			candidate.generation = generation
			return candidate
		},
		State: (*Connection).targetState, Setup: func(ctx context.Context, h *Connection) error { return h.open(ctx) }})
}
func (h *Connection) targetState() client.TargetState {
	return client.TargetState{Address: h.address, Done: h.setupDone, Err: &h.setupErr, Closed: &h.closed, Session: &h.session, Once: &h.closeOnce, Cancel: h.cancel}
}
func (m *Connection) open(ctx context.Context) error {
	c := m.client
	return c.core.ConnectTarget(ctx, m.targetState(), ceph.EntityTypeMDS, func(linked context.Context, authorizer *cephx.Authorizer) (*messenger.Transport, error) {
		return m.openFreshMDS(linked, policy.ServiceAuth{Authorizer: authorizer})
	}, func(tr *messenger.Transport, id uint64) (messenger.Config, func(*messenger.Session)) {
		config := c.core.SessionConfig()
		config.NextTransaction = c.nextMDSTransaction
		if m.standbyGID == 0 && c.options.EnableCephFS {
			// The CephFS profile is a lossless client, as native clients use
			// for MDS: transport faults resume the Messenger session.
			config.Resume = m.resumeTransport
			config.OnResume = func() { m.resumes.Add(1) }
		}
		config.OnMessage = m.dispatchMDSMessage
		config.OnClose = m.mdsTransportEnded
		return config, func(s *messenger.Session) {
			m.session, m.features, m.globalID = s, tr.Features, id
		}
	})
}
func (c *clientRef) nextMDSTransaction() (uint64, error) {
	return client.NextTargetTransaction(&c.mdsConns().next)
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
	return client.CloseTarget(m.client.core, m.targetState(), func() {
		m.client.mdsConns().conns.Release(m.registryKey(), m)
	})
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
