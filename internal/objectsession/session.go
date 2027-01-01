package objectsession

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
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
type Role[T any] struct {
	Identity func() policy.DaemonIdentity
	Deliver  func(uint64, uint32) daemoncore.Inbox[T]
	Expire   func(error) error
}

// Sessions owns a daemon's transaction namespace and outstanding call budget.
type Sessions[T any] struct {
	core       *daemoncore.Daemon
	role       Role[T]
	generation atomic.Uint64
	// Transactions is the last allocated TID. Only the exhaustion test sets it directly.
	Transactions atomic.Uint64
	calls        chan struct{}
}

// New shares one budget across all OSD targets of core.
func New[T any](core *daemoncore.Daemon, role Role[T], max int) *Sessions[T] {
	return &Sessions[T]{core: core, role: role, calls: make(chan struct{}, max)}
}

// InFlight counts calls holding a slot.
func (m *Sessions[T]) InFlight() int { return len(m.calls) }

// Session is a single authenticated connection to a caller-selected OSD.
type Session[T any] struct {
	owner                      *Sessions[T]
	session                    *messenger.Session
	inbound                    *daemon.Queue[T]
	target                     osd.Target
	name, generation, features uint64
	limit                      uint32
}

func (t *Sessions[T]) take() (uint64, error) {
	return client.NextTargetTransaction(&t.Transactions)
}

// Open binds the current identity to target for the session lifetime.
func (m *Sessions[T]) Open(ctx context.Context, target osd.Target) (*Session[T], error) {
	d := m.core
	options := d.Options()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, address, err := connect.SeedAddress(target.Address)
	if err != nil || target.ID < 0 || !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: OSD target requires a nonnegative ID and numeric v2 address")
	}
	var self policy.DaemonIdentity
	transport, err := d.DialService(ctx, address, ceph.EntityTypeOSD, uint64(target.ID), func() policy.DaemonIdentity { self = m.role.Identity(); return self })
	if err != nil {
		return nil, err
	}
	s := &Session[T]{owner: m, target: target,
		name: self.ID, generation: m.generation.Add(1), features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{}
	config.NextTransaction = m.take
	config.Replies = policy.Replies()
	delivery := m.role.Deliver(s.generation, s.limit)
	s.inbound = delivery.Queue
	config.OnMessage = delivery.Deliver
	config.OnClose = func(error) {}
	s.session, err = d.StartService(transport, config)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Target is the OSD this session was opened to.
func (s *Session[T]) Target() osd.Target { return s.target }

// MessengerName is the numeric name the session presented.
func (s *Session[T]) MessengerName() uint64 { return s.name }

// Generation is the session's local open count across the daemon's OSD
// sessions.
func (s *Session[T]) Generation() uint64 { return s.generation }

// Features are the session's negotiated features.
func (s *Session[T]) Features() uint64 { return s.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *Session[T]) Done() <-chan struct{} { return s.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *Session[T]) Err() error { return s.session.Err() }

// Next drains the role's unsolicited messages in arrival order.
func (s *Session[T]) Next(ctx context.Context) (T, error) {
	return s.inbound.Next(ctx, s.session, s.owner.role.Expire)
}

// Close ends the session and joins its workers. A request whose frame
// write had started ends with a messenger.OutcomeUnknownError.
func (s *Session[T]) Close() error {
	s.session.Fail(messenger.ErrClosed)
	s.session.Wait()
	return nil
}

func (s *Session[T]) call(ctx context.Context, encode func() (message.Message, error), submitted func(uint64), check func(message.Message) error) error {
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

func (s *Session[T]) invalid(err error) error {
	cause := fmt.Errorf("%w: invalid OSD reply: %w", message.ErrFrame, err)
	s.session.Fail(cause)
	return &messenger.OutcomeUnknownError{Cause: cause}
}

var conversions = clientconv.OSDOf[osd.Operation, osd.Reply, osd.MapBatch]()

// Request encodes a role-approved operation vector and validates its reply.
func (s *Session[T]) Request(ctx context.Context, request osd.Request) (osd.Reply, error) {
	return s.request(ctx, request, conversions.Operation, nil)
}

// RequestWith applies daemon-specific inputs after taking a request slot.
// The caller has already checked the role's operation subset and length.
func (s *Session[T]) RequestWith(ctx context.Context, request osd.Request, adjust func(*osdproto.Request)) (osd.Reply, error) {
	return s.request(ctx, request, conversions.RequestOperation, adjust)
}

func (s *Session[T]) request(ctx context.Context, request osd.Request, convert func(osd.Operation) osdproto.Operation, adjust func(*osdproto.Request)) (osd.Reply, error) {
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
			input.Operations[i] = convert(op)
		}
		if adjust != nil {
			adjust(&input)
		}
		m, err := osdproto.EncodeObjecterRequest(input, s.features, s.limit)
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
		decode := osdproto.DecodeReply
		if s.features&(1<<ceph.FeatureNewOSDOpReplyEncoding) != 0 {
			decode = osdproto.DecodeReplyV8
		}
		decoded, err := decode(reply, s.limit)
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
