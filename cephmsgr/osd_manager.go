package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"strconv"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD role's MGR session (ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc as an
// OSD runs it). DialManager connects to the active MGR the consumer names,
// with a CephX MGR service authorizer from the daemon's tickets, presenting
// HELLO entity type OSD, CLIENT_IDENT numeric name <id> and the public
// address vector, under the lossy_client policy a stock OSD's MgrClient
// uses; it requires SERVER_IDENT to name the MGR global ID the consumer
// gave. A stock MGR closes an OSD session whose OSD is not up in its OSDMap
// (DaemonServer::handle_open), so a consumer opens it after its boot was
// accepted. Nothing is sent on the consumer's behalf: no MMgrOpen, no
// periodic report and no reconnection. Inbound MMgrConfigure and MMgrClose
// are decoded; every other message is delivered raw, in order, bounded by
// MaxInboundBytes as on the MON session.

// ErrOSDPeerExpired refuses a send through an OSD-role MGR or heartbeat
// session that has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrOSDPeerExpired = errors.New("ceph: OSD role peer session ended")

// MGR statistics an OSD reports (MPGStats). The raw structures are the
// consumer's encodings of osd_stat_t 14/2, pg_stat_t 30/22 and
// store_statfs_t 1/1 (osd/osd_types.h); the library checks only their
// structure envelopes, PG order and pool order.
type (
	OSDPGStats       = mgr.PGStatsData
	OSDRawPGStat     = mgr.RawPGStat
	OSDRawPoolStatfs = mgr.RawPoolStatfs
)

// osdPeer is one OSD-role session the daemon opened or accepted besides its
// MON session: a MGR session or a heartbeat session.
type osdPeer struct {
	daemon     *OSDDaemon
	session    *messenger.Session
	inbound    *daemon.Queue[OSDControlMessage]
	peer       uint8
	generation uint64
	features   uint64
	limit      uint32
	// public decodes the client operation traffic of a public session
	// (osd_client_traffic.go); peerID is the peer's presented numeric name.
	public bool
	peerID uint64
}

func (p *osdPeer) receive(m message.Message) error {
	if p.public {
		out, err := p.decodeOSDPublic(m)
		if err != nil {
			return err
		}
		return pushOSD(p.inbound, out, m)
	}
	out, err := decodeOSDControl(m, p.peer, p.generation, p.limit)
	if err != nil {
		return err
	}
	return pushOSD(p.inbound, out, m)
}

func osdPeerExpired(cause error) error {
	return fmt.Errorf("%w: %w", ErrOSDPeerExpired, daemon.NotSent(cause))
}

// send delivers message as OSDMonitorSession sends do: nil once the frame
// was written, ErrOSDPeerExpired when the session had ended before the
// write started, an messenger.OutcomeUnknownError when it started and then failed.
func (p *osdPeer) send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	if cause := p.session.Err(); cause != nil {
		return osdPeerExpired(cause)
	}
	err = p.session.Deliver(ctx, message)
	if errors.Is(err, messenger.ErrNotSent) && ctx.Err() == nil && p.session.Err() != nil {
		return osdPeerExpired(p.session.Err())
	}
	return err
}

func (p *osdPeer) next(ctx context.Context) (OSDControlMessage, error) {
	return p.inbound.Next(ctx, p.session, osdPeerExpired)
}

func (p *osdPeer) close() error {
	p.session.Fail(messenger.ErrClosed)
	p.session.Wait()
	return nil
}

// dialPeer opens one lossy OSD-role session to address, whose SERVER_IDENT
// must name entity role with numeric ID expectedID, with an authorizer for
// service, presenting self. The daemon adopts the session (presence.Daemon.Adopt).
func (o *OSDDaemon) dialPeer(ctx context.Context, address ceph.Address, role uint8, expectedID uint64, service uint32, self policy.DaemonIdentity) (*osdPeer, error) {
	d := o.core
	options := d.Options()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	err := d.Terminal()
	if err != nil {
		return nil, err
	}
	if !address.Endpoint.IsValid() || (address.Type != 1 && address.Type != 2) {
		return nil, errors.New("ceph: an OSD-role peer address needs type 1 or 2 and an endpoint")
	}
	authorizer, err := o.ticket().Authorizer(service)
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
	transport, err := policy.HandshakeDaemon(linked, conn, address, role, expectedID, policy.ServiceAuth{Authorizer: authorizer}, self, connect.Mode(options.ConnectionMode), options.MaxFrameSize, options.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	p := &osdPeer{daemon: o, inbound: daemon.NewQueue[OSDControlMessage](o.role.maxInboundBytes), peer: role, generation: o.generations.Add(1), features: transport.Features, limit: options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout}
	p.session = messenger.New(transport, config, p.receive, func(error) {})
	if !d.Adopt(p.session) {
		p.session.Fail(messenger.ErrClosed)
		p.session.Wait()
		return nil, messenger.ErrClosed
	}
	return p, nil
}

// OSDManagerSession is one session of this OSD to a MGR. Its methods are
// safe for concurrent use; Close ends it, and the daemon's Close or failure
// also ends it.
type OSDManagerSession struct {
	peer        *osdPeer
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
func (o *OSDDaemon) DialManager(ctx context.Context, globalID uint64, addresses []presence.ManagerAddress) (*OSDManagerSession, error) {
	if globalID == 0 {
		return nil, errors.New("ceph: a MGR session needs the MGR's global ID")
	}
	self := policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(o.id), Addresses: o.role.public, Supported: policy.OSDMgrFeatures, Required: policy.OSDPeerRequiredFeatures}
	var failures []error
	for _, address := range presence.WireAddresses(addresses) {
		if address.Type != 2 {
			continue
		}
		p, err := o.dialPeer(ctx, address, uint8(ceph.EntityTypeMgr), globalID, ceph.EntityTypeMgr, self)
		if err == nil {
			return &OSDManagerSession{peer: p, mgrGlobalID: globalID, endpoint: connect.DialAddress(address)}, nil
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

// Generation is the session's local dial count, shared with heartbeat
// sessions.
func (m *OSDManagerSession) Generation() uint64 { return m.peer.generation }

// ManagerGlobalID is the MGR global ID SERVER_IDENT named.
func (m *OSDManagerSession) ManagerGlobalID() uint64 { return m.mgrGlobalID }

// Endpoint is the dialed MGR address.
func (m *OSDManagerSession) Endpoint() string { return m.endpoint }

// Features are the session's negotiated features.
func (m *OSDManagerSession) Features() uint64 { return m.peer.features }

// Done is closed once the session has ended; Err is then its cause.
func (m *OSDManagerSession) Done() <-chan struct{} { return m.peer.session.Done() }
func (m *OSDManagerSession) Err() error            { return m.peer.session.Err() }

// Next returns the oldest undelivered inbound message (Peer is MGR). After
// the session ended and its queue drained it returns ErrOSDPeerExpired with
// the cause. ctx bounds only this wait.
func (m *OSDManagerSession) Next(ctx context.Context) (OSDControlMessage, error) {
	return m.peer.next(ctx)
}

// Close ends the session and joins its workers.
func (m *OSDManagerSession) Close() error { return m.peer.close() }

// SendOpen sends MMgrOpen 3/1 as a stock OSD does: daemon name the OSD ID,
// no service, with the consumer's config and config-defaults blobs. An
// open over the frame limit is refused with ErrOSDControlContent.
func (m *OSDManagerSession) SendOpen(ctx context.Context, config, configDefaults []byte) error {
	message, err := mgr.EncodeMgrDaemonOpen(strconv.FormatInt(int64(m.peer.daemon.id), 10), config, configDefaults, m.peer.limit)
	return m.peer.send(ctx, message, osdContent(err))
}

// SendReport sends MMgrReport 9/1 with r as given (see
// mgr.EncodeMgrDaemonReport for the complete encodings it requires).
//
// The packed counters are checked first against this session's counter
// declarations, as the MGR will read them (mgr.MgrCounterSchema, which
// follows ceph/ceph/blob/v20.2.4/src/mgr/DaemonState.cc
// DaemonPerfCounters::update): r's declarations are added and its
// withdrawals removed, and Packed must be one 1/1 structure holding exactly
// the values of the resulting paths in ascending order. A stock MGR decodes
// that buffer in its dispatcher without catching a decode error, so a
// report that fails there, an empty Packed included, aborts the MGR; such a
// report is refused here with ErrOSDControlContent and nothing is sent.
// The session's declarations advance only when the report's frame was
// written (nil) or its write started and failed (an messenger.OutcomeUnknownError,
// after which the MGR may hold them); on every other error, an encoding
// refusal included, nothing reached the MGR and they stay as they were.
// A stock MGR keeps the first type declared for a path by any daemon; a
// consumer that declares a known path with another type is not detected.
func (m *OSDManagerSession) SendReport(ctx context.Context, r presence.MgrDaemonReport) error {
	m.reports.Lock()
	defer m.reports.Unlock()
	next := m.counters.Clone()
	if _, err := next.Apply(r); err != nil {
		return fmt.Errorf("%w: %w", ErrOSDControlContent, err)
	}
	message, err := mgr.EncodeMgrDaemonReport(r, m.peer.limit)
	if err != nil {
		return err
	}
	err = m.peer.send(ctx, message, nil)
	var unknown *messenger.OutcomeUnknownError
	if err == nil || errors.As(err, &unknown) {
		m.counters = next
	}
	return err
}

// SendPGStats sends MPGStats 2/1 with the consumer's epoch, statistics and
// PaxosVersion preserved.
func (m *OSDManagerSession) SendPGStats(ctx context.Context, s OSDPGStats) error {
	message, err := mgr.EncodePGStatsRaw(s, m.peer.limit)
	return m.peer.send(ctx, message, err)
}
