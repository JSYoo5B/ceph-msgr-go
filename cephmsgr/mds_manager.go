package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// MDS role's MGR session and command acceptor (part 1 of the MDS daemon
// role; mds_daemon.go).
//
// MGR session. DialManager connects to the active MGR the consumer names,
// with a CephX MGR service authorizer from the daemon's tickets,
// presenting HELLO entity type MDS, the daemon's messenger name and address
// vector, under the lossy_client policy a stock MDS's MgrClient uses; it
// requires SERVER_IDENT to name the MGR global ID the consumer gave. A
// stock MGR closes the session of a daemon whose metadata it has not
// loaded yet and fetches it ("mds metadata", which the MON keeps from the
// boot beacon's sys_info), expecting a reconnect (DaemonServer::handle_open
// and handle_report); reconnecting is the consumer's. Nothing is sent on
// the consumer's behalf: no MMgrOpen, no periodic report, no reconnection,
// and no MMgrClose, which a stock MgrClient sends only for a service daemon
// (MgrClient::shutdown). Inbound MMgrConfigure and MMgrClose are decoded;
// every other message is delivered raw, in order, bounded by
// MaxInboundBytes; overflow ends that session with ErrMDSInboundOverflow.
//
// Command acceptor. Listen accepts the CLIENT and MGR connections that
// carry `ceph tell mds.<name>` (a stock CLI's libcephfs Client::mds_command,
// and a MGR's) on a listener the consumer bound, as MgrListener does for a
// MGR: each peer's MDS service authorizer is verified against the daemon's
// rotating MDS secrets, the peer's CLIENT_IDENT numeric name must be its
// ticket's global ID, and SERVER_IDENT names the daemon's messenger name
// at that handshake with the address vector given. The session is lossy:
// a stock client adopts the LOSSY flag SERVER_IDENT carries
// (ProtocolV2::handle_server_ident). Only MCommand is decoded
// (MgrInboundMessage.Command); MgrPeerCommand.Reply answers with
// MCommandReply and its TID. Admission (the consumer's Authorize hook) and
// the reply, -EACCES unless the caps allow everything as a stock MDS
// answers (MDSDaemon::handle_command), are the consumer's. Decision: the
// stateful CLIENT session of a filesystem client is part 4 of the role and
// is not accepted here.

// ErrMDSPeerExpired refuses a send through an MDS-role MGR or OSD session
// that has ended. It wraps ErrNotSent and the session's cause.
var ErrMDSPeerExpired = errors.New("ceph: MDS role peer session ended")

// mdsPeer is one MGR session the daemon opened.
type mdsPeer struct {
	daemon     *MDSDaemon
	session    *session.Session
	inbound    *inboundQueue[MDSControlMessage]
	generation uint64
	features   uint64
	limit      uint32
}

func (p *mdsPeer) receive(m msgr.MessageData) error {
	out, err := decodeMDSControl(m, entityMGR, p.generation, 0, p.limit)
	if err != nil {
		return err
	}
	if !p.inbound.push(out, messageCost(m)) {
		return ErrMDSInboundOverflow
	}
	return nil
}

func mdsPeerExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrMDSPeerExpired, notSent(cause))
}

// send delivers message as MDSMonitorSession sends do: nil once the frame
// was written, ErrMDSPeerExpired when the session had ended before the
// write started, an OutcomeUnknownError when it started and then failed.
func (p *mdsPeer) send(ctx context.Context, message msgr.MessageData, err error) error {
	if err != nil {
		return err
	}
	if cause := p.session.Err(); cause != nil {
		return mdsPeerExpired(cause)
	}
	err = p.session.Deliver(ctx, message)
	if errors.Is(err, ErrNotSent) && ctx.Err() == nil && p.session.Err() != nil {
		return mdsPeerExpired(p.session.Err())
	}
	return err
}

// MDSManagerSession is one session of this MDS to a MGR. Its methods are
// safe for concurrent use; Close ends it, and the daemon's Close or failure
// also ends it.
type MDSManagerSession struct {
	peer        *mdsPeer
	mgrGlobalID uint64
	endpoint    string

	// reports serializes SendReport and guards counters, the counter
	// declarations of this session as the MGR has been sent them.
	reports  sync.Mutex
	counters msgr.MgrCounterSchema
}

// DialManager connects to the MGR whose global ID is globalID at one of
// addresses (tried in order, msgr2 addresses only), normally the
// ActiveGlobalID and ActiveAddresses of the latest MgrMap; ctx bounds setup
// only.
func (m *MDSDaemon) DialManager(ctx context.Context, globalID uint64, addresses []ManagerAddress) (*MDSManagerSession, error) {
	if globalID == 0 {
		return nil, errors.New("ceph: a MGR session needs the MGR's global ID")
	}
	var failures []error
	for _, address := range wireAddresses(addresses) {
		if address.Type != 2 {
			continue
		}
		p, err := m.dialManager(ctx, address, globalID)
		if err == nil {
			return &MDSManagerSession{peer: p, mgrGlobalID: globalID, endpoint: dialAddress(address)}, nil
		}
		if ctx.Err() != nil || errors.Is(err, ErrClosed) || errors.Is(err, cephx.ErrTicket) {
			return nil, err
		}
		failures = append(failures, err)
	}
	if len(failures) == 0 {
		return nil, errors.New("ceph: no msgr2 MGR address")
	}
	return nil, errors.Join(failures...)
}

func (m *MDSDaemon) dialManager(ctx context.Context, address msgr.Address, globalID uint64) (*mdsPeer, error) {
	d := m.core
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	err := d.terminalLocked()
	d.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: a MGR address needs an endpoint")
	}
	authorizer, err := m.ticket().Authorizer(cephx.ServiceMgr)
	if err != nil {
		return nil, err
	}
	linked, release := context.WithTimeout(ctx, d.options.ConnectTimeout)
	stop := context.AfterFunc(d.ctx, release)
	defer func() { stop(); release() }()
	conn, err := d.options.DialContext(linked, "tcp", dialAddress(address))
	if err != nil {
		return nil, err
	}
	self := m.role.identity(session.MDSMgrFeatures, session.MDSMgrRequiredFeatures)
	transport, err := session.HandshakeDaemon(linked, conn, address, entityMGR, globalID, session.ServiceAuth{Authorizer: authorizer}, self, d.options.ConnectionMode.sessionMode(), d.options.MaxFrameSize, d.options.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	p := &mdsPeer{daemon: m, inbound: newInboundQueue[MDSControlMessage](m.role.maxInboundBytes), generation: m.generations.Add(1), features: transport.Features, limit: d.options.MaxFrameSize}
	config := session.Config{WriteTimeout: d.options.ConnectTimeout, KeepaliveInterval: d.options.KeepaliveInterval, KeepaliveTimeout: d.options.KeepaliveTimeout, Inbound: true}
	p.session = session.New(transport, config, p.receive, func(error) {})
	if !d.adopt(p.session) {
		p.session.Fail(ErrClosed)
		p.session.Wait()
		return nil, ErrClosed
	}
	return p, nil
}

// Generation is the session's local dial count.
func (s *MDSManagerSession) Generation() uint64 { return s.peer.generation }

// ManagerGlobalID is the MGR global ID SERVER_IDENT named.
func (s *MDSManagerSession) ManagerGlobalID() uint64 { return s.mgrGlobalID }

// Endpoint is the dialed MGR address.
func (s *MDSManagerSession) Endpoint() string { return s.endpoint }

// Features are the session's negotiated features.
func (s *MDSManagerSession) Features() uint64 { return s.peer.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *MDSManagerSession) Done() <-chan struct{} { return s.peer.session.Done() }
func (s *MDSManagerSession) Err() error            { return s.peer.session.Err() }

// Next returns the oldest undelivered inbound message (Peer is MGR). After
// the session ended and its queue drained it returns ErrMDSPeerExpired with
// the cause. ctx bounds only this wait.
func (s *MDSManagerSession) Next(ctx context.Context) (MDSControlMessage, error) {
	return s.peer.inbound.next(ctx, s.peer.session, mdsPeerExpired)
}

// Close ends the session and joins its workers.
func (s *MDSManagerSession) Close() error {
	s.peer.session.Fail(ErrClosed)
	s.peer.session.Wait()
	return nil
}

// SendOpen sends MMgrOpen 3/1 as a stock MDS does: daemon name the
// daemon's <name>, no service, with the consumer's config and
// config-defaults blobs.
func (s *MDSManagerSession) SendOpen(ctx context.Context, config, configDefaults []byte) error {
	message, err := msgr.EncodeMgrDaemonOpen(s.peer.daemon.Identity().Name, config, configDefaults, s.peer.limit)
	return s.peer.send(ctx, message, err)
}

// SendReport sends MMgrReport 9/1 with r as given (a stock MDS carries its
// metric report as the MDS metric payload; see msgr.EncodeMgrDaemonReport
// for the complete encodings it requires).
//
// The packed counters are checked first against this session's counter
// declarations, as the MGR will read them (msgr.MgrCounterSchema, which
// follows ceph/ceph/blob/v20.2.4/src/mgr/DaemonState.cc
// DaemonPerfCounters::update): r's declarations are added and its
// withdrawals removed, and Packed must be one 1/1 structure holding exactly
// the values of the resulting paths in ascending order. A stock MGR decodes
// that buffer in its dispatcher without catching a decode error, so a
// report that fails there, an empty Packed included, aborts the MGR; such a
// report is refused here with an error wrapping msgr.ErrDaemonClientContent
// and nothing is sent. A report the encoder refuses (a frame over the
// limit, an invalid metric payload) is refused the same way. The session's
// declarations advance only when the report's frame was written (nil) or
// its write started and failed (an OutcomeUnknownError, after which the
// MGR may hold them); on every other error nothing reached the MGR and
// they stay as they were.
func (s *MDSManagerSession) SendReport(ctx context.Context, r MgrDaemonReport) error {
	s.reports.Lock()
	defer s.reports.Unlock()
	next := s.counters.Clone()
	if _, err := next.Apply(r); err != nil {
		return fmt.Errorf("%w: %w", msgr.ErrDaemonClientContent, err)
	}
	message, err := msgr.EncodeMgrDaemonReport(r, s.peer.limit)
	if err != nil {
		return err
	}
	err = s.peer.send(ctx, message, nil)
	var unknown *OutcomeUnknownError
	if err == nil || errors.As(err, &unknown) {
		s.counters = next
	}
	return err
}

// Listen starts the daemon's command acceptor on options.Listener (see the
// package section above). options mean what they mean for
// MgrDaemon.Listen; Addresses is normally the daemon's own address vector.
// The rotating MDS secrets verify each authorizer, so a peer is admitted
// only once WaitRotatingKeys has returned a set holding its ticket's
// secret ID. Closing the daemon closes the listener and joins its workers.
func (m *MDSDaemon) Listen(options MgrListenerOptions) (*MgrListener, error) {
	role := acceptorRole{
		self: entityMDS, service: cephx.ServiceMDS, serverID: m.role.name.Load, commandsOnly: true,
		peers: map[uint8]session.AcceptPeerFeatures{
			entityTypeClient: {Supported: session.MDSCommandClientFeatures, Required: session.MDSCommandClientRequiredFeatures},
			entityMGR:        {Supported: session.MDSCommandMgrFeatures, Required: session.MDSCommandMgrRequiredFeatures},
		},
	}
	return m.core.listen(options, role)
}
