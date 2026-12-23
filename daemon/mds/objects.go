package mds

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MDS daemon role, part 3: role-authenticated journal and metadata object
// traffic (daemon/mds). A stock MDS's Objecter shares the MDS
// messenger (MDSRank::MDSRank), so its OSD sessions are MDS sessions: they
// present HELLO entity type MDS, the daemon's messenger name as CLIENT_IDENT
// numeric name (the rank it holds or its GID in standby-replay) and its
// address vector, with a CephX OSD
// service authorizer built from the mds.<name> ticket, under the stock MDS's
// default policy lossy_client(OSDREPLYMUX). Native reference
// (ceph/ceph/blob/v20.2.4/src/): ceph_mds.cc main, mds/MDSRank.cc,
// osdc/Objecter.cc, osdc/Journaler.cc, osdc/Filer.cc, messages/MOSDOp.h and
// osd/PrimaryLogPG.cc.
//
// The OSD names an operation by the message source and the
// client incarnation when the request carries no explicit reqid
// (MOSDOp::get_reqid), which the v6 request of package internal/proto/osd never
// does; so an operation's osd_reqid_t is mds.<messenger name> with the
// request's ClientIncarnation and the session's TID. A stock MDS passes its
// MDSMap incarnation as that incarnation (MDSRankDispatcher::handle_mds_map,
// Objecter::set_client_incarnation); the consumer supplies it per request.
// Transaction IDs come from one counter per daemon, as a stock Objecter's
// do, so no two sessions of a daemon reuse a TID. The session keeps the
// messenger name it was opened with (SetMessengerName affects later
// sessions only); when the consumer's rank changes, opening new sessions is
// the consumer's decision. A stock OSD registers an MDS's lossy sessions by
// the peer's address vector (its default stateless_registered_server
// policy), so a second session of the daemon to the same OSD replaces the
// first: the OSD closes the older connection, whose session then ends, as
// a stock MDS's Objecter keeps one connection per OSD. The OSD accepts the
// replacement only when its CLIENT_IDENT global sequence is not below the
// existing connection's, and otherwise drops the new connection as stale
// (ProtocolV2::handle_existing_connection), so the daemon's OSD sessions
// present one increasing global sequence, as a stock messenger does.
//
// The library supports the operations the pinned MDS issues on journal,
// table, session, open-file, dirfrag and backtrace objects (mds/,
// osdc/Journaler.cc
// and osdc/Filer.cc): Read, Write, WriteFull, Zero, Truncate, Stat, Create
// and Delete; OmapGetValues, OmapGetValuesByKeys, OmapGetHeader,
// OmapSetValues, OmapSetHeader, OmapRemoveKeys and OmapClear; GetXattr and
// SetXattr; plus Call with a raw class payload (input and output carried as
// bytes), which src/mds does not issue at the pinned tag but a consumer may.
// Every request is a MOSDOp v6 encoded by osdproto.EncodeRequest from the
// caller's object, locator, map epoch, flags and payloads, and every reply a
// MOSDOpReply 6/2 decoded and checked against the request by the same code
// the CLIENT OSD session uses. Caller placement (the v8/v9 forms), watch,
// cache-tier and explicit resubmission are not part of this subset and are
// refused before anything is sent (cephosd.ErrOperation). No
// placement is computed, no redirect followed, no request repeated: the
// consumer owns journal formats, replay and routing.
//
// At most Options.MaxInFlight requests are outstanding
// across the daemon's OSD sessions; a request beyond it waits for a slot,
// before anything is encoded or sent, until ctx ends (its error is
// returned) or the session ends (ErrPeerExpired). A slot is released
// when its request returns, whatever the outcome.
//
// As in osd.Connection.Request, an OSD result code below zero is
// an osd.Error with the reply (osd.Blocklisted, -108, once the MON
// blocklisted the daemon's address vector, as MDSMonitor::fail_mds_gid
// does), a failure before the request's frame was written wraps messenger.ErrNotSent,
// and a loss after its write started is a messenger.OutcomeUnknownError: the OSD
// may have executed it. Inbound messages that answer no request (MOSDMap
// the OSD shares, MOSDBackoff) are delivered raw in arrival order through
// Next, bounded by MaxInboundBytes; overflow ends the session with
// ErrInboundOverflow.

// mdsObjectOperations is the part-3 operation subset.
var mdsObjectOperations = map[osd.Opcode]bool{
	osd.Opcode(ceph.OSDOpRead): true, osd.Opcode(ceph.OSDOpWrite): true, osd.Opcode(ceph.OSDOpWriteFull): true, osd.Opcode(ceph.OSDOpZero): true,
	osd.Opcode(ceph.OSDOpTruncate): true, osd.Opcode(ceph.OSDOpStat): true, osd.Opcode(ceph.OSDOpCreate): true, osd.Opcode(ceph.OSDOpDelete): true,
	osd.Opcode(ceph.OSDOpOmapGetValues): true, osd.Opcode(ceph.OSDOpOmapGetValuesByKeys): true, osd.Opcode(ceph.OSDOpOmapGetHeader): true,
	osd.Opcode(ceph.OSDOpOmapSetValues): true, osd.Opcode(ceph.OSDOpOmapSetHeader): true, osd.Opcode(ceph.OSDOpOmapRemoveKeys): true,
	osd.Opcode(ceph.OSDOpOmapClear): true, osd.Opcode(ceph.OSDOpGetXattr): true, osd.Opcode(ceph.OSDOpSetXattr): true, osd.Opcode(ceph.OSDOpCall): true,
}

// ObjectSession is one OSD session of an MDS daemon. Its methods are safe
// for concurrent use; Close ends it, and the daemon's Close or failure also
// ends it.
type ObjectSession struct {
	daemon     *Daemon
	session    *messenger.Session
	inbound    *daemon.Queue[ControlMessage]
	target     osd.Target
	name       uint64
	generation uint64
	features   uint64
	limit      uint32
}

// mdsObjectTransactions is a daemon's Objecter TID counter.
type mdsObjectTransactions struct{ next atomic.Uint64 }

func (t *mdsObjectTransactions) take() (uint64, error) {
	for {
		previous := t.next.Load()
		if previous == math.MaxUint64 {
			return 0, errors.New("ceph: MDS object transaction IDs exhausted")
		}
		if t.next.CompareAndSwap(previous, previous+1) {
			return previous + 1, nil
		}
	}
}

// OpenOSD opens an OSD session to target, an OSD the consumer chose from
// its own OSDMap: target.ID must be the OSD's number, which its SERVER_IDENT
// must name, and target.Address its msgr2 public address with the nonce the
// OSDMap lists (v2:ip:port/nonce): the OSD drops a session whose target
// address is not one of its own. ctx bounds setup only. The daemon must hold an OSD service ticket (the MON issues it with
// the daemon's other service tickets); a refusal by the OSD (a key without
// osd caps on the pool is refused per request, not here) is returned as it
// is.
// If Daemon.Close interrupts setup, the error matches messenger.ErrClosed.
func (m *Daemon) OpenOSD(ctx context.Context, target osd.Target) (*ObjectSession, error) {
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
	authorizer, err := m.ticket().Authorizer(ceph.EntityTypeOSD)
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
	self := m.role.identity(policy.MDSOSDFeatures, policy.MDSOSDRequiredFeatures)
	self.Instance = m.objectInstance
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
	s := &ObjectSession{daemon: m, inbound: daemon.NewQueue[ControlMessage](m.role.maxInboundBytes), target: target,
		name: self.ID, generation: m.objectGenerations.Add(1), features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval,
		KeepaliveTimeout: options.KeepaliveTimeout, NextTransaction: m.objectTransactions.take, Replies: policy.Replies()}
	config.OnMessage = s.receive
	config.OnClose = func(error) {}
	s.session = messenger.New(transport, config)
	if !d.Adopt(s.session) {
		s.session.Fail(messenger.ErrClosed)
		s.session.Wait()
		return nil, messenger.ErrClosed
	}
	return s, nil
}

func (s *ObjectSession) receive(m message.Message) error {
	out, err := decodeMDSControl(m, uint8(ceph.EntityTypeOSD), s.generation, 0, s.limit)
	if err != nil {
		return err
	}
	if !s.inbound.Push(out, daemon.Cost(m)) {
		return ErrInboundOverflow
	}
	return nil
}

// Target is the OSD this session was opened to.
func (s *ObjectSession) Target() osd.Target { return s.target }

// MessengerName is the numeric name the session presented.
func (s *ObjectSession) MessengerName() uint64 { return s.name }

// Generation is the session's local open count across the daemon's OSD
// sessions.
func (s *ObjectSession) Generation() uint64 { return s.generation }

// Features are the session's negotiated features.
func (s *ObjectSession) Features() uint64 { return s.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *ObjectSession) Done() <-chan struct{} { return s.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *ObjectSession) Err() error { return s.session.Err() }

// Next returns the oldest undelivered inbound message that answered no
// request (Peer is OSD; its segments are raw). After the session ended
// and its queue drained it returns ErrPeerExpired with the cause. ctx
// bounds only this wait.
func (s *ObjectSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.inbound.Next(ctx, s.session, mdsPeerExpired)
}

// Close ends the session and joins its workers. A request whose frame
// write had started ends with a messenger.OutcomeUnknownError.
func (s *ObjectSession) Close() error {
	s.session.Fail(messenger.ErrClosed)
	s.session.Wait()
	return nil
}

// Request sends one object operation vector of the part-3 subset (see the
// section above) and returns the OSD's reply. ctx governs the local wait;
// failures before writing wrap messenger.ErrNotSent. Cancellation after
// the write started yields a messenger.OutcomeUnknownError,
// never a remote cancellation.
func (s *ObjectSession) Request(ctx context.Context, request osd.Request) (osd.Reply, error) {
	var result osd.Reply
	if err := ctx.Err(); err != nil {
		return result, daemon.NotSent(err)
	}
	if request.Placement != nil || request.Resubmit != nil || request.RetryAttempt != 0 || request.IgnoreCache || request.IgnoreOverlay {
		return result, daemon.NotSent(fmt.Errorf("%w: an MDS object request carries no placement, resubmission or cache-tier flag", cephosd.ErrOperation))
	}
	if len(request.Operations) == 0 || len(request.Operations) > osdproto.MaxOperations {
		return result, daemon.NotSent(osdproto.ErrRequest)
	}
	for _, op := range request.Operations {
		if !mdsObjectOperations[op.Code] {
			return result, daemon.NotSent(fmt.Errorf("%w: opcode %#x is outside the MDS object subset", cephosd.ErrOperation, uint16(op.Code)))
		}
	}
	if cause := s.session.Err(); cause != nil {
		return result, mdsPeerExpired(cause)
	}
	if err := osdproto.OmapEntryBound(len(request.Operations), func(i int) (int, int) {
		return len(request.Operations[i].Omap.Entries), len(request.Operations[i].Omap.Assertions)
	}, s.limit); err != nil {
		return result, daemon.NotSent(err)
	}
	// One MaxInFlight slot, taken before anything is copied or encoded and
	// held until the reply or the failure: without it the session's pending
	// calls would be bounded by nothing a peer that never replies respects.
	select {
	case s.daemon.objectCalls <- struct{}{}:
		defer func() { <-s.daemon.objectCalls }()
	case <-ctx.Done():
		return result, daemon.NotSent(ctx.Err())
	case <-s.session.Done():
		return result, mdsPeerExpired(s.session.Err())
	}
	input := osdproto.Request{
		ClientInc: request.ClientIncarnation, MTimeSeconds: request.ModificationTime.Seconds, MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		MapEpoch: request.MapEpoch, Object: request.Object.Name, Hash: request.Object.Hash,
		Locator:    cephosd.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
		Operations: make([]osdproto.Operation, len(request.Operations)),
		ReadSnap:   request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots,
		EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce, BalanceReads: request.BalanceReads,
		LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect, OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks}
	for i, op := range request.Operations {
		input.Operations[i] = osdConversions.Operation(op)
	}
	m, err := osdproto.EncodeRequest(input, s.features, s.limit)
	if err != nil {
		if errors.Is(err, osdproto.ErrFeatures) {
			err = fmt.Errorf("%w: %w", ceph.ErrFeatures, err)
		}
		return result, daemon.NotSent(err)
	}
	globalID := s.daemon.Identity().GlobalID
	reply, err := s.session.Call(ctx, m)
	result.Submission = osd.Submission{Transaction: reply.Transaction, GlobalID: globalID, ClientIncarnation: request.ClientIncarnation, MapEpoch: request.MapEpoch}
	if err != nil {
		var unknown *messenger.OutcomeUnknownError
		if errors.As(err, &unknown) {
			return result, err
		}
		if cause := s.session.Err(); cause != nil && ctx.Err() == nil && errors.Is(err, cause) {
			return result, mdsPeerExpired(err)
		}
		return result, daemon.NotSent(err)
	}
	decoded, err := osdproto.DecodeReply(reply, s.limit)
	submission := result.Submission
	result = osdConversions.Reply(decoded)
	result.Submission = submission
	result.Transaction, result.GlobalID = reply.Transaction, globalID
	redirect := errors.Is(err, cephosd.ErrRedirect)
	if err == nil || redirect {
		err = osdproto.ValidateReply(input, decoded, redirect)
	}
	if err != nil {
		cause := fmt.Errorf("%w: invalid OSD reply: %w", message.ErrFrame, err)
		s.session.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	if redirect {
		return result, cephosd.ErrRedirect
	}
	if result.Code < 0 {
		return result, &osd.Error{Code: result.Code}
	}
	return result, nil
}
