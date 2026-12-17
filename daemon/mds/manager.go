package mds

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// DialManager connects to the active MGR the consumer names,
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
// MaxInboundBytes; overflow ends that session with ErrInboundOverflow.
//
// The MDS messenger, which accepts MGR command peers, CLIENT sessions and
// MDS-peer sessions, is Daemon.Serve.

// ErrPeerExpired refuses a send through an MDS-role MGR or OSD session
// that has ended, wrapping messenger.ErrNotSent and the session's cause; Next of an
// ended MDS peer or CLIENT session returns it wrapping
// the cause.
var ErrPeerExpired = errors.New("ceph: MDS role peer session ended")

// mdsPeer is one MGR session the daemon opened.
type mdsPeer struct {
	daemon     *Daemon
	session    *messenger.Session
	inbound    *daemon.Queue[ControlMessage]
	generation uint64
	features   uint64
	limit      uint32
}

func (p *mdsPeer) receive(m message.Message) error {
	out, err := decodeMDSControl(m, uint8(ceph.EntityTypeMgr), p.generation, 0, p.limit)
	if err != nil {
		return err
	}
	if !p.inbound.Push(out, daemon.Cost(m)) {
		return ErrInboundOverflow
	}
	return nil
}

func mdsPeerExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrPeerExpired, daemon.NotSent(cause))
}

// send delivers message as MonitorSession sends do: nil once the frame
// was written, ErrPeerExpired when the session had ended before the
// write started, a messenger.OutcomeUnknownError when it started and then failed.
func (p *mdsPeer) send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	if cause := p.session.Err(); cause != nil {
		return mdsPeerExpired(cause)
	}
	err = p.session.Deliver(ctx, message)
	if errors.Is(err, messenger.ErrNotSent) && ctx.Err() == nil && p.session.Err() != nil {
		return mdsPeerExpired(p.session.Err())
	}
	return err
}

// ManagerSession is one session of this MDS to a MGR. Its methods are
// safe for concurrent use; Close ends it, and the daemon's Close or failure
// also ends it.
type ManagerSession struct {
	peer        *mdsPeer
	mgrGlobalID uint64
	endpoint    string

	// reports serializes SendReport and guards counters, the counter
	// declarations of this session as the MGR has been sent them.
	reports  sync.Mutex
	counters mgr.MgrCounterSchema
}

// DialManager connects to the MGR whose global ID is globalID at one of
// addresses (tried in order, msgr2 addresses only), normally the
// ActiveGlobalID and ActiveAddresses of the latest MgrMap; ctx bounds setup
// only.
func (m *Daemon) DialManager(ctx context.Context, globalID uint64, addresses []ceph.Address) (*ManagerSession, error) {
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
		p, err := m.dialManager(ctx, address, globalID)
		if err == nil {
			return &ManagerSession{peer: p, mgrGlobalID: globalID, endpoint: connect.DialAddress(address)}, nil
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

func (m *Daemon) dialManager(ctx context.Context, address ceph.Address, globalID uint64) (*mdsPeer, error) {
	d := m.core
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
	authorizer, err := m.ticket().Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		return nil, err
	}
	linked, release := context.WithTimeout(ctx, options.ConnectTimeout)
	stop := context.AfterFunc(d.Context(), release)
	defer func() { stop(); release() }()
	conn, err := options.DialContext(linked, "tcp", connect.DialAddress(address))
	if err != nil {
		return nil, err
	}
	self := m.role.identity(policy.MDSMgrFeatures, policy.MDSMgrRequiredFeatures)
	transport, err := policy.HandshakeDaemon(linked, conn, policy.DialOptions{Target: address,
		Role:    uint8(ceph.EntityTypeMgr),
		PeerID:  policy.PeerID(globalID),
		Auth:    policy.ServiceAuth{Authorizer: authorizer},
		Mode:    connect.Mode(options.ConnectionMode),
		Limit:   options.MaxFrameSize,
		Timeout: options.ConnectTimeout}, self)
	if err != nil {
		return nil, err
	}
	p := &mdsPeer{daemon: m, inbound: daemon.NewQueue[ControlMessage](m.role.maxInboundBytes), generation: m.generations.Add(1), features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout}
	config.OnMessage = p.receive
	config.OnClose = func(error) {}
	p.session = messenger.New(transport, config)
	if !d.Adopt(p.session) {
		p.session.Fail(messenger.ErrClosed)
		p.session.Wait()
		return nil, messenger.ErrClosed
	}
	return p, nil
}

// Generation is the session's local dial count.
func (s *ManagerSession) Generation() uint64 { return s.peer.generation }

// ManagerGlobalID is the MGR global ID SERVER_IDENT named.
func (s *ManagerSession) ManagerGlobalID() uint64 { return s.mgrGlobalID }

// Endpoint is the dialed MGR address.
func (s *ManagerSession) Endpoint() string { return s.endpoint }

// Features are the session's negotiated features.
func (s *ManagerSession) Features() uint64 { return s.peer.features }

// Done is closed once the session has ended; Err is then its cause.
func (s *ManagerSession) Done() <-chan struct{} { return s.peer.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *ManagerSession) Err() error { return s.peer.session.Err() }

// Next returns the oldest undelivered inbound message (Peer is MGR). After
// the session ended and its queue drained it returns ErrPeerExpired with
// the cause. ctx bounds only this wait.
func (s *ManagerSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.peer.inbound.Next(ctx, s.peer.session, mdsPeerExpired)
}

// Close ends the session and joins its workers.
func (s *ManagerSession) Close() error {
	s.peer.session.Fail(messenger.ErrClosed)
	s.peer.session.Wait()
	return nil
}

// SendOpen sends MMgrOpen 3/1 as a stock MDS does: daemon name the
// daemon's <name>, no service, with the consumer's config and
// config-defaults blobs.
func (s *ManagerSession) SendOpen(ctx context.Context, config, configDefaults []byte) error {
	message, err := mgr.EncodeMgrDaemonOpen(s.peer.daemon.Identity().Name, config, configDefaults, s.peer.limit)
	return s.peer.send(ctx, message, err)
}

// SendReport sends MMgrReport 9/1 with r as given (a stock MDS carries its
// metric report as the MDS metric payload; see mgr.EncodeMgrDaemonReport
// for the complete encodings it requires).
//
// The packed counters are checked first against this session's counter
// declarations, as the MGR will read them (mgr.MgrCounterSchema, which
// follows ceph/ceph/blob/v20.2.4/src/mgr/DaemonState.cc
// DaemonPerfCounters::update): r's declarations are added and its
// withdrawals removed, and Packed must be one 1/1 structure holding exactly
// the values of the resulting paths in ascending order. A stock MGR decodes
// that buffer in its dispatcher without catching a decode error, so a
// report that fails there, an empty Packed included, aborts the MGR; such a
// report is refused here with an error wrapping ceph.ErrDaemonClientContent
// and nothing is sent. A report the encoder refuses (a frame over the
// limit, an invalid metric payload) is refused the same way. The session's
// declarations advance only when the report's frame was written (nil) or
// its write started and failed (a messenger.OutcomeUnknownError, after which the
// MGR may hold them); on every other error nothing reached the MGR and
// they stay as they were.
func (s *ManagerSession) SendReport(ctx context.Context, r cephmgr.MgrDaemonReport) error {
	s.reports.Lock()
	defer s.reports.Unlock()
	next := s.counters.Clone()
	if _, err := next.Apply(r); err != nil {
		return fmt.Errorf("%w: %w", codec.ErrDaemonClientContent, err)
	}
	message, err := mgr.EncodeMgrDaemonReport(r, s.peer.limit)
	if err != nil {
		return err
	}
	err = s.peer.send(ctx, message, nil)
	var unknown *messenger.OutcomeUnknownError
	if err == nil || errors.As(err, &unknown) {
		s.counters = next
	}
	return err
}
