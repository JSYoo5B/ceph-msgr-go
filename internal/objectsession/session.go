package objectsession

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clientconv"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Role supplies the identity, unsolicited message sink and terminal error of a daemon.
type Role struct {
	Identity func() policy.DaemonIdentity
	Deliver  func(uint64, uint32) daemoncore.Delivery
	Expire   func(error) error
}

// Sessions owns a daemon's transaction namespace and outstanding call budget.
type Sessions struct {
	core       *daemoncore.Daemon
	role       Role
	generation atomic.Uint64
	// Transactions is the last allocated TID. Only the exhaustion test sets it directly.
	Transactions atomic.Uint64
	calls        chan struct{}
}

// New shares one budget across all OSD targets of core.
func New(core *daemoncore.Daemon, role Role, max int) *Sessions {
	return &Sessions{core: core, role: role, calls: make(chan struct{}, max)}
}

// InFlight counts calls holding a slot.
func (m *Sessions) InFlight() int { return len(m.calls) }

// Session is a single authenticated connection to a caller-selected OSD.
type Session struct {
	owner                      *Sessions
	session                    *messenger.Session
	inbound                    any
	target                     osd.Target
	name, generation, features uint64
	limit                      uint32
}

func (t *Sessions) take() (uint64, error) {
	for {
		previous := t.Transactions.Load()
		if previous == math.MaxUint64 {
			return 0, errors.New("ceph: OSD transaction IDs exhausted")
		}
		if t.Transactions.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// Open binds the current identity to target for the session lifetime.
func (m *Sessions) Open(ctx context.Context, target osd.Target) (*Session, error) {
	d := m.core
	options := d.Options()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, address, err := connect.SeedAddress(target.Address)
	if err != nil || target.ID < 0 || !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: OSD target requires a nonnegative ID and numeric v2 address")
	}
	err = d.Terminal()
	if err != nil {
		return nil, err
	}
	authorizer, err := d.Ticket().Authorizer(ceph.EntityTypeOSD)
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
	self := m.role.Identity()
	transport, err := policy.HandshakeDaemon(linked, conn, policy.DialOptions{Target: address,
		Role:    uint8(ceph.EntityTypeOSD),
		PeerID:  policy.PeerID(uint64(target.ID)),
		Auth:    policy.ServiceAuth{Authorizer: authorizer},
		Mode:    connect.Mode(options.ConnectionMode),
		Limit:   options.MaxFrameSize,
		Timeout: options.ConnectTimeout}, self)
	if err != nil {
		return nil, d.DialError(err)
	}
	s := &Session{owner: m, target: target,
		name: self.ID, generation: m.generation.Add(1), features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, NextTransaction: m.take, Replies: policy.Replies()}
	delivery := m.role.Deliver(s.generation, s.limit)
	s.inbound = delivery.Queue
	config.OnMessage = delivery.Deliver
	config.OnClose = func(error) {}
	s.session = messenger.New(transport, config)
	if !d.Adopt(s.session) {
		s.session.Fail(messenger.ErrClosed)
		s.session.Wait()
		return nil, messenger.ErrClosed
	}
	return s, nil
}

// Target is the OSD this session was opened to.
func (s *Session) Target() osd.Target { return s.target }

// MessengerName is the numeric name the session presented.
func (s *Session) MessengerName() uint64 { return s.name }

// Generation is the session's local open count across the daemon's OSD
// sessions.
func (s *Session) Generation() uint64 { return s.generation }

// Features are the session's negotiated features.
func (s *Session) Features() uint64 { return s.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *Session) Done() <-chan struct{} { return s.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *Session) Err() error { return s.session.Err() }

// Next drains the role's unsolicited messages in arrival order.
func Next[T any](ctx context.Context, s *Session) (T, error) {
	return s.inbound.(*daemon.Queue[T]).Next(ctx, s.session, s.owner.role.Expire)
}

// Close ends the session and joins its workers. A request whose frame
// write had started ends with a messenger.OutcomeUnknownError.
func (s *Session) Close() error {
	s.session.Fail(messenger.ErrClosed)
	s.session.Wait()
	return nil
}

func (s *Session) call(ctx context.Context, encode func() (message.Message, error), submitted func(uint64), check func(message.Message) error) error {
	if err := ctx.Err(); err != nil {
		return daemon.NotSent(err)
	}
	if cause := s.session.Err(); cause != nil {
		return s.owner.role.Expire(cause)
	}
	// One MaxInFlight slot, taken before anything is copied or encoded and
	// held until the reply or the failure: without it the session's pending
	// calls would be bounded by nothing a peer that never replies respects.
	select {
	case s.owner.calls <- struct{}{}:
		defer func() { <-s.owner.calls }()
	case <-ctx.Done():
		return daemon.NotSent(ctx.Err())
	case <-s.session.Done():
		return s.owner.role.Expire(s.session.Err())
	}

	m, err := encode()
	if err != nil {
		return daemon.NotSent(err)
	}
	reply, err := s.session.Call(ctx, m)
	submitted(reply.Transaction)
	if err != nil {
		var unknown *messenger.OutcomeUnknownError
		if errors.As(err, &unknown) {
			return err
		}
		if cause := s.session.Err(); cause != nil && ctx.Err() == nil && errors.Is(err, cause) {
			return s.owner.role.Expire(err)
		}
		return daemon.NotSent(err)
	}

	return check(reply)
}

func (s *Session) invalid(err error) error {
	cause := fmt.Errorf("%w: invalid OSD reply: %w", message.ErrFrame, err)
	s.session.Fail(cause)
	return &messenger.OutcomeUnknownError{Cause: cause}
}

var conversions = clientconv.OSDOf[osd.Operation, osd.Reply, osd.MapBatch]()

// Request encodes a role-approved operation vector and validates its reply.
func (s *Session) Request(ctx context.Context, request osd.Request) (osd.Reply, error) {
	return s.RequestWith(ctx, request, nil)
}

// RequestWith applies daemon-specific inputs after taking a request slot.
// The caller has already checked the role's operation subset and length.
func (s *Session) RequestWith(ctx context.Context, request osd.Request, adjust func(*osdproto.Request)) (osd.Reply, error) {
	var result osd.Reply
	if cause := s.session.Err(); cause != nil {
		return result, s.owner.role.Expire(cause)
	}
	if err := osdproto.OmapEntryBound(len(request.Operations), func(i int) (int, int) {
		return len(request.Operations[i].Omap.Entries), len(request.Operations[i].Omap.Assertions)
	}, s.limit); err != nil {
		return result, daemon.NotSent(err)
	}

	var input osdproto.Request
	globalID := s.owner.core.Identity().GlobalID
	err := s.call(ctx, func() (message.Message, error) {
		input = osdproto.Request{
			ClientInc: request.ClientIncarnation, MTimeSeconds: request.ModificationTime.Seconds, MTimeNanoseconds: request.ModificationTime.Nanoseconds,
			MapEpoch: request.MapEpoch, Object: request.Object.Name, Hash: request.Object.Hash,
			Locator:    cephosd.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
			Operations: make([]osdproto.Operation, len(request.Operations)),
			ReadSnap:   request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots,
			EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce, BalanceReads: request.BalanceReads,
			LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect, OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks}
		for i, op := range request.Operations {
			if adjust != nil {
				input.Operations[i] = conversions.RequestOperation(op)
			} else {
				input.Operations[i] = conversions.Operation(op)
			}
		}
		if adjust != nil {
			adjust(&input)
		}
		m, err := osdproto.EncodeRequest(input, s.features, s.limit)
		if err != nil {
			if errors.Is(err, osdproto.ErrFeatures) {
				err = fmt.Errorf("%w: %w", ceph.ErrFeatures, err)
			}
			return message.Message{}, err
		}

		return m, nil
	}, func(tid uint64) {
		result.Submission = osd.Submission{Transaction: tid, GlobalID: globalID, ClientIncarnation: request.ClientIncarnation, MapEpoch: request.MapEpoch}
	}, func(reply message.Message) error {
		decoded, err := osdproto.DecodeReply(reply, s.limit)
		submission := result.Submission
		result = conversions.Reply(decoded)
		result.Submission = submission
		result.Transaction, result.GlobalID = reply.Transaction, globalID
		redirect := errors.Is(err, cephosd.ErrRedirect)
		if err == nil || redirect {
			err = osdproto.ValidateReply(input, decoded, redirect)
		}
		if err != nil {
			return s.invalid(err)
		}
		if redirect {
			return cephosd.ErrRedirect
		}
		conversions.Outputs(&result, decoded)
		if result.Code < 0 {
			return &osd.Error{Code: result.Code}
		}
		return nil
	})
	return result, err
}
