package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MDS daemon role, part 3: role-authenticated journal and metadata object
// traffic (internal/mdsrole). A stock MDS's Objecter shares the MDS
// messenger (MDSRank::MDSRank), so its OSD sessions are MDS sessions: they
// present HELLO entity type MDS, the daemon's messenger name as CLIENT_IDENT
// numeric name (the rank it holds) and its address vector, with a CephX OSD
// service authorizer built from the mds.<name> ticket, under the stock MDS's
// default policy lossy_client(OSDREPLYMUX). Native reference
// (ceph/ceph/blob/v20.2.4/src/): ceph_mds.cc main, mds/MDSRank.cc,
// osdc/Objecter.cc, osdc/Journaler.cc, osdc/Filer.cc, messages/MOSDOp.h and
// osd/PrimaryLogPG.cc.
//
// Identity. The OSD names an operation by the message source and the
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
// Operations. Exactly the subset the pinned MDS issues on journal, table,
// session, open-file, dirfrag and backtrace objects (mds/, osdc/Journaler.cc
// and osdc/Filer.cc): Read, Write, WriteFull, Zero, Truncate, Stat, Create
// and Delete; OmapGetValues, OmapGetValuesByKeys, OmapGetHeader,
// OmapSetValues, OmapSetHeader, OmapRemoveKeys and OmapClear; GetXattr and
// SetXattr; plus Call with a raw class payload (input and output carried as
// bytes), which src/mds does not issue at the pinned tag but a consumer may.
// Every request is a MOSDOp v6 encoded by osd.EncodeRequest from the
// caller's object, locator, map epoch, flags and payloads, and every reply a
// MOSDOpReply 6/2 decoded and checked against the request by the same code
// the CLIENT OSD session uses. Caller placement (the v8/v9 forms), watch,
// cache-tier and explicit resubmission are not part of this subset and are
// refused before anything is sent (ErrUnsupportedOSDOperation). No
// placement is computed, no redirect followed, no request repeated: the
// consumer owns journal formats, replay and routing.
//
// Admission. At most MDSDaemonOptions.MaxInFlight requests are outstanding
// across the daemon's OSD sessions; a request beyond it waits for a slot,
// before anything is encoded or sent, until ctx ends (its error is
// returned) or the session ends (ErrMDSPeerExpired). A slot is released
// when its request returns, whatever the outcome.
//
// Outcomes. As for OSDConnection.Request: an OSD result code below zero is
// an OSDError with the reply (OSDBlocklisted, -108, once the MON
// blocklisted the daemon's address vector, as MDSMonitor::fail_mds_gid
// does), a failure before the request's frame was written wraps messenger.ErrNotSent,
// and a loss after its write started is an messenger.OutcomeUnknownError: the OSD
// may have executed it. Inbound messages that answer no request (MOSDMap
// the OSD shares, MOSDBackoff) are delivered raw in arrival order through
// Next, bounded by MaxInboundBytes; overflow ends the session with
// ErrMDSInboundOverflow.

// mdsObjectOperations is the part-3 operation subset.
var mdsObjectOperations = map[OSDOpcode]bool{
	OSDOpcode(ceph.OSDOpRead): true, OSDOpcode(ceph.OSDOpWrite): true, OSDOpcode(ceph.OSDOpWriteFull): true, OSDOpcode(ceph.OSDOpZero): true,
	OSDOpcode(ceph.OSDOpTruncate): true, OSDOpcode(ceph.OSDOpStat): true, OSDOpcode(ceph.OSDOpCreate): true, OSDOpcode(ceph.OSDOpDelete): true,
	OSDOpcode(ceph.OSDOpOmapGetValues): true, OSDOpcode(ceph.OSDOpOmapGetValuesByKeys): true, OSDOpcode(ceph.OSDOpOmapGetHeader): true,
	OSDOpcode(ceph.OSDOpOmapSetValues): true, OSDOpcode(ceph.OSDOpOmapSetHeader): true, OSDOpcode(ceph.OSDOpOmapRemoveKeys): true,
	OSDOpcode(ceph.OSDOpOmapClear): true, OSDOpcode(ceph.OSDOpGetXattr): true, OSDOpcode(ceph.OSDOpSetXattr): true, OSDOpcode(ceph.OSDOpCall): true,
}

// MDSObjectSession is one OSD session of an MDS daemon. Its methods are safe
// for concurrent use; Close ends it, and the daemon's Close or failure also
// ends it.
type MDSObjectSession struct {
	daemon     *MDSDaemon
	session    *messenger.Session
	inbound    *inboundQueue[MDSControlMessage]
	target     OSDTarget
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
func (m *MDSDaemon) OpenOSD(ctx context.Context, target OSDTarget) (*MDSObjectSession, error) {
	d := m.core
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	_, address, err := connect.SeedAddress(target.Address)
	if err != nil || target.ID < 0 || !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: OSD target requires a nonnegative ID and numeric v2 address")
	}
	d.mu.Lock()
	err = d.terminalLocked()
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	authorizer, err := m.ticket().Authorizer(ceph.EntityTypeOSD)
	if err != nil {
		return nil, err
	}
	linked, release := context.WithTimeout(ctx, d.options.ConnectTimeout)
	stop := context.AfterFunc(d.ctx, release)
	defer func() { stop(); release() }()
	conn, err := d.options.DialContext(linked, "tcp", connect.DialAddress(address))
	if err != nil {
		return nil, err
	}
	self := m.role.identity(policy.MDSOSDFeatures, policy.MDSOSDRequiredFeatures)
	self.Instance = m.objectInstance
	transport, err := policy.HandshakeDaemon(linked, conn, address, uint8(ceph.EntityTypeOSD), uint64(target.ID), policy.ServiceAuth{Authorizer: authorizer}, self, connect.Mode(d.options.ConnectionMode), d.options.MaxFrameSize, d.options.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	s := &MDSObjectSession{daemon: m, inbound: newInboundQueue[MDSControlMessage](m.role.maxInboundBytes), target: target,
		name: self.ID, generation: m.objectGenerations.Add(1), features: transport.Features, limit: d.options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: d.options.ConnectTimeout, KeepaliveInterval: d.options.KeepaliveInterval,
		KeepaliveTimeout: d.options.KeepaliveTimeout, NextTransaction: m.objectTransactions.take}
	s.session = messenger.New(transport, config, s.receive, func(error) {})
	if !d.adopt(s.session) {
		s.session.Fail(messenger.ErrClosed)
		s.session.Wait()
		return nil, messenger.ErrClosed
	}
	return s, nil
}

func (s *MDSObjectSession) receive(m message.Message) error {
	out, err := decodeMDSControl(m, uint8(ceph.EntityTypeOSD), s.generation, 0, s.limit)
	if err != nil {
		return err
	}
	if !s.inbound.push(out, messageCost(m)) {
		return ErrMDSInboundOverflow
	}
	return nil
}

// Target is the OSD this session was opened to.
func (s *MDSObjectSession) Target() OSDTarget { return s.target }

// MessengerName is the numeric name the session presented.
func (s *MDSObjectSession) MessengerName() uint64 { return s.name }

// Generation is the session's local open count across the daemon's OSD
// sessions.
func (s *MDSObjectSession) Generation() uint64 { return s.generation }

// Features are the session's negotiated features.
func (s *MDSObjectSession) Features() uint64 { return s.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *MDSObjectSession) Done() <-chan struct{} { return s.session.Done() }
func (s *MDSObjectSession) Err() error            { return s.session.Err() }

// Next returns the oldest undelivered inbound message that answered no
// request (Peer is OSD; its segments are raw). After the session ended
// and its queue drained it returns ErrMDSPeerExpired with the cause. ctx
// bounds only this wait.
func (s *MDSObjectSession) Next(ctx context.Context) (MDSControlMessage, error) {
	return s.inbound.next(ctx, s.session, mdsPeerExpired)
}

// Close ends the session and joins its workers. A request whose frame
// write had started ends with an messenger.OutcomeUnknownError.
func (s *MDSObjectSession) Close() error {
	s.session.Fail(messenger.ErrClosed)
	s.session.Wait()
	return nil
}

// Request sends one object operation vector of the part-3 subset (see the
// section above) and returns the OSD's reply. ctx governs the local wait;
// its cancellation after the write started yields an messenger.OutcomeUnknownError,
// never a remote cancellation.
func (s *MDSObjectSession) Request(ctx context.Context, request OSDRequest) (OSDReply, error) {
	var result OSDReply
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if request.Placement != nil || request.Resubmit != nil || request.RetryAttempt != 0 || request.IgnoreCache || request.IgnoreOverlay {
		return result, fmt.Errorf("%w: an MDS object request carries no placement, resubmission or cache-tier flag", ErrUnsupportedOSDOperation)
	}
	if len(request.Operations) == 0 || len(request.Operations) > osd.MaxOperations {
		return result, osd.ErrRequest
	}
	for _, op := range request.Operations {
		if !mdsObjectOperations[op.Code] {
			return result, fmt.Errorf("%w: opcode %#x is outside the MDS object subset", ErrUnsupportedOSDOperation, uint16(op.Code))
		}
	}
	if cause := s.session.Err(); cause != nil {
		return result, mdsPeerExpired(cause)
	}
	if err := osd.OmapEntryBound(len(request.Operations), func(i int) (int, int) {
		return len(request.Operations[i].Omap.Entries), len(request.Operations[i].Omap.Assertions)
	}, s.limit); err != nil {
		return result, err
	}
	// One MaxInFlight slot, taken before anything is copied or encoded and
	// held until the reply or the failure: without it the session's pending
	// calls would be bounded by nothing a peer that never replies respects.
	select {
	case s.daemon.objectCalls <- struct{}{}:
		defer func() { <-s.daemon.objectCalls }()
	case <-ctx.Done():
		return result, ctx.Err()
	case <-s.session.Done():
		return result, mdsPeerExpired(s.session.Err())
	}
	input := osd.Request{
		ClientInc: request.ClientIncarnation, MTimeSeconds: request.ModificationTime.Seconds, MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		MapEpoch: request.MapEpoch, Object: request.Object.Name, Hash: request.Object.Hash,
		Locator:    osd.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
		Operations: make([]osd.Operation, len(request.Operations)),
		ReadSnap:   request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots,
		EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce, BalanceReads: request.BalanceReads,
		LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect, OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks}
	for i, op := range request.Operations {
		input.Operations[i] = osd.Operation{Code: uint16(op.Code), Flags: uint32(op.Flags), Offset: op.Offset, Length: op.Length,
			TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence, Data: op.Data, Version: op.Version,
			Xattr: xattrWireInput(op.Xattr), Omap: omapWireInput(op.Omap), Class: classWireInput(op.Class)}
	}
	m, err := osd.EncodeRequest(input, s.features, s.limit)
	if err != nil {
		if errors.Is(err, osd.ErrFeatures) {
			err = fmt.Errorf("%w: %w", control.ErrUnsupportedFeatures, err)
		}
		return result, err
	}
	globalID := s.daemon.Identity().GlobalID
	reply, err := s.session.Call(ctx, m)
	result.Submission = OSDSubmission{Transaction: reply.Transaction, GlobalID: globalID, ClientIncarnation: request.ClientIncarnation, MapEpoch: request.MapEpoch}
	if err != nil {
		if cause := s.session.Err(); errors.Is(err, messenger.ErrNotSent) && ctx.Err() == nil && cause != nil {
			return result, mdsPeerExpired(cause)
		}
		return result, err
	}
	decoded, err := osd.DecodeReply(reply, s.limit)
	submission := result.Submission
	result = publicOSDReply(decoded)
	result.Submission = submission
	result.Transaction, result.GlobalID = reply.Transaction, globalID
	redirect := errors.Is(err, osd.ErrRedirect)
	if err == nil || redirect {
		err = osd.ValidateReply(input, decoded, redirect)
	}
	if err != nil {
		cause := fmt.Errorf("%w: invalid OSD reply: %w", message.ErrFrame, err)
		s.session.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	if redirect {
		return result, ErrOSDRedirect
	}
	if result.Code < 0 {
		return result, &OSDError{Code: result.Code}
	}
	return result, nil
}
