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
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ManagerRole supplies the dialer's identity and its generation, inbound
// delivery and expiry callbacks for each connection to a manager.
type ManagerRole[T any] struct {
	Name       string
	Identity   policy.DaemonIdentity
	Generation func() uint64
	Receive    func(uint64, uint32) Inbox[T]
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
func (p *managerPeer[T]) send(ctx context.Context, m message.Message) error {
	return daemon.Deliver(ctx, p.session, m, p.role.Expire)
}

// ManagerSession owns one authenticated MGR connection and inbound queue.
// Close ends it. Reconnecting requires a separate DialManager call.
type ManagerSession[T any] struct {
	peer        *managerPeer[T]
	mgrGlobalID uint64
	endpoint    string

	reports ManagerReports
}

// DialManager connects to the MGR identified by dial.GlobalID at one of
// dial.Addresses (tried in order, msgr2 addresses only), normally the
// ActiveGlobalID and ActiveAddresses of the latest MgrMap; ctx bounds setup
// only.
func DialManager[T any](ctx context.Context, d *Daemon, role ManagerRole[T], dial presence.ManagerDial) (*ManagerSession[T], error) {
	globalID, addresses := dial.GlobalID, dial.Addresses
	if globalID == 0 {
		return nil, errors.New("ceph: a MGR session needs the MGR's global ID")
	}
	return TryManagers(ctx, addresses, func(address ceph.Address) (*ManagerSession[T], error) {
		p, err := dialManager(ctx, d, role, address, globalID)
		if err != nil {
			return nil, err
		}
		return &ManagerSession[T]{peer: p, mgrGlobalID: globalID, endpoint: connect.DialAddress(address)}, nil
	})
}

// TryManagers snapshots the map before invoking a custom dialer. A
// ticket or lifetime failure applies to all remaining candidates.
func TryManagers[T any](ctx context.Context, addresses []ceph.Address, dial func(ceph.Address) (*T, error)) (*T, error) {
	var failures []error
	for _, address := range slices.Clone(addresses) {
		if address.Type != ceph.AddressMsgr2 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !address.Endpoint.IsValid() {
			failures = append(failures, errors.New("ceph: a MGR address needs an endpoint"))
			continue
		}
		session, err := dial(address)
		if err == nil {
			return session, nil
		}
		failures = append(failures, err)
		if ctx.Err() != nil || errors.Is(err, messenger.ErrClosed) || errors.Is(err, cephx.ErrTicket) {
			break
		}
	}
	if len(failures) == 0 {
		return nil, errors.New("ceph: no msgr2 MGR address")
	}
	return nil, errors.Join(failures...)
}

func dialManager[T any](ctx context.Context, d *Daemon, role ManagerRole[T], address ceph.Address, globalID uint64) (*managerPeer[T], error) {

	options := d.Options()
	transport, err := d.DialService(ctx, address, ceph.EntityTypeMgr, globalID, func() policy.DaemonIdentity { return role.Identity })
	if err != nil {
		return nil, err
	}
	gen := role.Generation()
	delivery := role.Receive(gen, options.MaxFrameSize)
	p := &managerPeer[T]{role: role, inbound: delivery.Queue, generation: gen, features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{}
	config.OnMessage = delivery.Deliver
	p.session, err = d.StartService(transport, config)
	if err != nil {
		return nil, err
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
	if err != nil {
		return daemon.NotSent(err)
	}
	return s.peer.send(ctx, message)
}

// SendReport commits the schema on a completed or uncertain write.
func (s *ManagerSession[T]) SendReport(ctx context.Context, r cephmgr.MgrDaemonReport) error {
	return s.reports.Send(ctx, r, s.peer.limit, s.peer.send)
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
	if _, err := next.Apply(r, limit); err != nil {
		return daemon.NotSent(fmt.Errorf("%w: %w", ceph.ErrDaemonClientContent, err))
	}
	message, err := mgr.EncodeMgrDaemonReport(r, limit)
	if err != nil {
		return daemon.NotSent(err)
	}
	err = deliver(ctx, message)
	var unknown *messenger.OutcomeUnknownError
	if err == nil || errors.As(err, &unknown) {
		s.counters = next
	}
	return err
}

func (s *ManagerSession[T]) Limit() uint32 { return s.peer.limit }
func SendManager[T any](ctx context.Context, s *ManagerSession[T], msg message.Message) error {
	return s.peer.send(ctx, msg)
}
