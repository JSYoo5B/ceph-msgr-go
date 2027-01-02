package mds

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/objectsession"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// mdsObjectOperations is the MDS object operation subset.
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
//
// The session carries journal and metadata object traffic authenticated
// as the MDS. A stock MDS's Objecter shares the MDS
// messenger (MDSRank::MDSRank), so its OSD sessions are MDS sessions: they
// present HELLO entity type MDS, the daemon's messenger name as CLIENT_IDENT
// numeric name (the rank it holds or its GID in standby-replay) and its
// address vector, with a CephX OSD
// service authorizer built from the mds.<name> ticket, under the stock MDS's
// default policy lossy_client(OSDREPLYMUX). See Ceph v20.2.4
// src/ceph_mds.cc main, src/mds/MDSRank.cc,
// src/osdc/Objecter.cc, src/osdc/Journaler.cc, src/osdc/Filer.cc,
// src/messages/MOSDOp.h and src/osd/PrimaryLogPG.cc.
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
type ObjectSession struct {
	session *objectsession.Session[ControlMessage]
}

func (r *presenceRole) objectDelivery(gen uint64, limit uint32) daemoncore.Inbox[ControlMessage] {
	return daemoncore.QueueDelivery(r.maxInboundBytes, func(m message.Message) (ControlMessage, error) {
		return decodeMDSControl(m, uint8(ceph.EntityTypeOSD), gen, 0, limit)
	}, func() error { return ErrInboundOverflow })
}

func (r *presenceRole) objectRole(instance *messenger.Instance) objectsession.Role[ControlMessage] {
	return objectsession.Role[ControlMessage]{Identity: func() policy.DaemonIdentity {
		self := r.identity(policy.MDSOSDFeatures|r.osdCrush, policy.MDSOSDRequiredFeatures)
		self.Instance = instance
		return self
	}, Deliver: r.objectDelivery, Expire: mdsPeerExpired}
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

	session, err := m.objects.Open(ctx, target)
	if err != nil {
		return nil, err
	}
	return &ObjectSession{session}, nil
}

// Target is the OSD this session was opened to.
func (s *ObjectSession) Target() osd.Target { return s.session.Target() }

// MessengerName is the numeric name the session presented.
func (s *ObjectSession) MessengerName() uint64 { return s.session.MessengerName() }

// Generation is the session's local open count across the daemon's OSD
// sessions.
func (s *ObjectSession) Generation() uint64 { return s.session.Generation() }

// Features are the session's negotiated features.
func (s *ObjectSession) Features() uint64 { return s.session.Features() }

// Done is closed once the session has ended; Err is then its cause.
func (s *ObjectSession) Done() <-chan struct{} { return s.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *ObjectSession) Err() error { return s.session.Err() }

// Next returns the oldest undelivered inbound message that answered no
// request (Peer is OSD; its segments are raw). After the session ended
// and its queue drained it returns ErrPeerExpired with the cause. ctx
// bounds only this wait.
func (s *ObjectSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.session.Next(ctx)
}

// Close ends the session and joins its workers. A request whose frame
// write had started ends with a messenger.OutcomeUnknownError.
func (s *ObjectSession) Close() error {
	return s.session.Close()
}

// Request sends one object operation vector of the MDS object subset (see
// ObjectSession) and returns the OSD's reply. ctx governs the local wait;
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
	return s.session.Request(ctx, request)
}
