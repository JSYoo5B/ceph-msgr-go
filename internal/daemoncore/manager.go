package daemoncore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type ManagerRole[T any] struct {
	Name       string
	Identity   policy.DaemonIdentity
	Generation func() uint64
	Receive    func(uint64, uint32) Delivery
	Expire     func(error) error
}
type managerPeer[T any] struct {
	role       ManagerRole[T]
	session    *messenger.Session
	inbound    *daemon.Queue[T]
	generation uint64
	features   uint64
	limit      uint32
}

// send delivers message as MonitorSession sends do: nil once the frame
// was written, ErrPeerExpired when the session had ended before the
// write started, a messenger.OutcomeUnknownError when it started and then failed.
func (p *managerPeer[T]) send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	if cause := p.session.Err(); cause != nil {
		return p.role.Expire(cause)
	}
	err = p.session.Deliver(ctx, message)
	if errors.Is(err, messenger.ErrNotSent) && ctx.Err() == nil && p.session.Err() != nil {
		return p.role.Expire(p.session.Err())
	}
	return err
}

type ManagerSession[T any] struct {
	peer        *managerPeer[T]
	mgrGlobalID uint64
	endpoint    string

	reports ManagerReports
}

// DialManager connects to the MGR whose global ID is globalID at one of
// addresses (tried in order, msgr2 addresses only), normally the
// ActiveGlobalID and ActiveAddresses of the latest MgrMap; ctx bounds setup
// only.
func DialManager[T any](ctx context.Context, d *Daemon, role ManagerRole[T], dial presence.ManagerDial) (*ManagerSession[T], error) {
	globalID, addresses := dial.GlobalID, dial.Addresses
	if globalID == 0 {
		return nil, errors.New("ceph: a MGR session needs the MGR's global ID")
	}
	var failures []error
	// Iterate over a snapshot: the caller's DialContext runs synchronously
	// for each candidate and must not change the fallback order or values.
	for _, address := range slices.Clone(addresses) {
		if address.Type != 2 {
			continue
		}
		p, err := dialManager(ctx, d, role, address, globalID)
		if err == nil {
			return &ManagerSession[T]{peer: p, mgrGlobalID: globalID, endpoint: connect.DialAddress(address)}, nil
		}
		if ctx.Err() != nil || errors.Is(err, messenger.ErrClosed) || errors.Is(err, cephx.ErrTicket) {
			return nil, err
		}
		failures = append(failures, err)
	}
	if len(failures) == 0 {
		return nil, errors.New("ceph: no msgr2 MGR address")
	}
	return nil, errors.Join(failures...)
}

func dialManager[T any](ctx context.Context, d *Daemon, role ManagerRole[T], address ceph.Address, globalID uint64) (*managerPeer[T], error) {

	options := d.Options()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	err := d.Terminal()
	if err != nil {
		return nil, err
	}
	if !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: a MGR address needs an endpoint")
	}
	authorizer, err := d.Ticket().Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		return nil, err
	}
	linked, release := context.WithTimeout(ctx, options.ConnectTimeout)
	stop := context.AfterFunc(d.Context(), release)
	defer func() { stop(); release() }()
	conn, err := options.DialContext(linked, "tcp", connect.DialAddress(address))
	if err != nil {
		return nil, d.DialError(err)
	}
	self := role.Identity
	transport, err := policy.HandshakeDaemon(linked, conn, policy.DialOptions{
		Target: address, Role: uint8(ceph.EntityTypeMgr), PeerID: policy.PeerID(globalID),
		Auth: policy.ServiceAuth{Authorizer: authorizer}, Mode: connect.Mode(options.ConnectionMode),
		Limit: options.MaxFrameSize, Timeout: options.ConnectTimeout,
	}, self)
	if err != nil {
		return nil, d.DialError(err)
	}
	gen := role.Generation()
	delivery := role.Receive(gen, options.MaxFrameSize)
	p := &managerPeer[T]{role: role, inbound: delivery.Queue.(*daemon.Queue[T]), generation: gen, features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout}
	config.OnMessage = delivery.Deliver
	p.session = messenger.New(transport, config)
	if !d.Adopt(p.session) {
		p.session.Fail(messenger.ErrClosed)
		p.session.Wait()
		return nil, messenger.ErrClosed
	}
	return p, nil
}

// Generation is the session's local dial count.
func (s *ManagerSession[T]) Generation() uint64 { return s.peer.generation }

// ManagerGlobalID is the MGR global ID SERVER_IDENT named.
func (s *ManagerSession[T]) ManagerGlobalID() uint64 { return s.mgrGlobalID }

// Endpoint is the dialed MGR address.
func (s *ManagerSession[T]) Endpoint() string { return s.endpoint }

// Features are the session's negotiated features.
func (s *ManagerSession[T]) Features() uint64 { return s.peer.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *ManagerSession[T]) Done() <-chan struct{} { return s.peer.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *ManagerSession[T]) Err() error { return s.peer.session.Err() }

// Next returns the oldest undelivered inbound message (Peer is MGR). After
// the session ended and its queue drained it returns ErrPeerExpired with
// the cause. ctx bounds only this wait.
func (s *ManagerSession[T]) Next(ctx context.Context) (T, error) {
	return s.peer.inbound.Next(ctx, s.peer.session, s.peer.role.Expire)
}

// Close ends the session and joins its workers.
func (s *ManagerSession[T]) Close() error {
	s.peer.session.Fail(messenger.ErrClosed)
	s.peer.session.Wait()
	return nil
}

// SendOpen sends MMgrOpen 3/1 for this daemon: daemon name the
// role's name, no service, with the consumer's config and
// config-defaults blobs.
func (s *ManagerSession[T]) SendOpen(ctx context.Context, open presence.ManagerOpen) error {
	message, err := mgr.EncodeMgrDaemonOpen(s.peer.role.Name, "", open.Config, open.ConfigDefaults, s.peer.limit)
	return s.peer.send(ctx, message, err)
}

// SendReport commits the schema on a completed or uncertain write.
func (s *ManagerSession[T]) SendReport(ctx context.Context, r cephmgr.MgrDaemonReport) error {
	return s.reports.Send(ctx, r, s.peer.limit, func(ctx context.Context, m message.Message) error { return s.peer.send(ctx, m, nil) })
}

// ManagerReports serializes schema validation and delivery on one session.
// A completed or uncertain write commits its declarations.
type ManagerReports struct {
	once     sync.Once
	gate     chan struct{}
	counters mgr.MgrCounterSchema
}

// Send validates r against earlier declarations before calling deliver.
func (s *ManagerReports) Send(ctx context.Context, r cephmgr.MgrDaemonReport, limit uint32, deliver func(context.Context, message.Message) error) error {
	s.once.Do(func() { s.gate = make(chan struct{}, 1) })
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return daemon.NotSent(ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		return daemon.NotSent(err)
	}
	next := s.counters.Clone()
	if _, err := next.Apply(r); err != nil {
		return fmt.Errorf("%w: %w", ceph.ErrDaemonClientContent, err)
	}
	message, err := mgr.EncodeMgrDaemonReport(r, limit)
	if err != nil {
		return err
	}
	err = deliver(ctx, message)
	var unknown *messenger.OutcomeUnknownError
	if err == nil || errors.As(err, &unknown) {
		s.counters = next
	}
	return err
}

func (s *ManagerSession[T]) Limit() uint32 { return s.peer.limit }
func SendManager[T any](s *ManagerSession[T], ctx context.Context, msg message.Message, err error) error {
	return s.peer.send(ctx, msg, err)
}
