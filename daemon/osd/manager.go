package osd

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"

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

// ErrPeerExpired refuses a send through an OSD-role MGR or heartbeat
// session that has ended. It wraps messenger.ErrNotSent and the session's cause.
var ErrPeerExpired = errors.New("ceph: OSD role peer session ended")

// osdPeer is one OSD-role session the daemon opened or accepted besides its
// MON session: a heartbeat or public session.
type osdPeer struct {
	daemon      *Daemon
	session     *messenger.Session
	inbound     *daemon.Queue[ControlMessage]
	peer        uint8
	generation  uint64
	features    uint64
	limit       uint32
	compression messenger.Compression
	// public decodes the client operation traffic of a public session.
	// peerID is the peer's presented numeric name.
	public bool
	peerID uint64
}

// osdPeerCompression is what an acceptor of this role accepts: the
// configured methods from OSD peers and none from others, as a stock OSD
// compresses only toward OSDs.
func (o *Daemon) osdPeerCompression() map[uint8][]messenger.Compression {
	return map[uint8][]messenger.Compression{uint8(ceph.EntityTypeOSD): o.role.compression}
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
	return fmt.Errorf("%w: %w", ErrPeerExpired, daemon.NotSent(cause))
}

// send delivers message as MonitorSession sends do: nil once the frame
// was written, ErrPeerExpired when the session had ended before the
// write started, a messenger.OutcomeUnknownError when it started and then failed.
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

func (p *osdPeer) next(ctx context.Context) (ControlMessage, error) {
	return p.inbound.Next(ctx, p.session, osdPeerExpired)
}

func (p *osdPeer) close() error {
	p.session.Fail(messenger.ErrClosed)
	p.session.Wait()
	return nil
}

// dialPeer authenticates the heartbeat peer as the requested OSD. Its
// numeric ID varies with the target selected by DialHeartbeat.
func (o *Daemon) dialPeer(ctx context.Context, address ceph.Address, peerID int32, self policy.DaemonIdentity) (*osdPeer, error) {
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
	authorizer, err := o.ticket().Authorizer(ceph.EntityTypeOSD)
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
	transport, err := policy.HandshakeDaemon(linked, conn, policy.DialOptions{Target: address,
		Role:    uint8(ceph.EntityTypeOSD),
		PeerID:  policy.PeerID(uint64(peerID)),
		Auth:    policy.ServiceAuth{Authorizer: authorizer},
		Mode:    connect.Mode(options.ConnectionMode),
		Limit:   options.MaxFrameSize,
		Timeout: options.ConnectTimeout}, self)
	if err != nil {
		return nil, d.DialError(err)
	}
	p := &osdPeer{daemon: o, inbound: daemon.NewQueue[ControlMessage](o.role.maxInboundBytes), peer: uint8(ceph.EntityTypeOSD), generation: o.generations.Add(1), features: transport.Features, compression: transport.Compression, limit: options.MaxFrameSize}
	config := messenger.Config{WriteTimeout: options.ConnectTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout, Replies: policy.Replies()}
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

// ManagerSession is one connection to a MGR. The daemon closes it on failure or shutdown.
// SendOpen and SendReport use ceph.ErrDaemonClientContent for encoder
// and report schema refusals, including frames that do not fit.
// Generation shares the daemon's counter with dialed heartbeat sessions.
type ManagerSession interface {
	presence.Manager[ControlMessage]
	// SendPGStats sends MPGStats 2/1 on this session only, preserving
	// the supplied epoch, statistics and PaxosVersion.
	// Invalid PG content wraps cephosd.ErrOSDControlContent.
	SendPGStats(context.Context, cephmgr.PGStatsData) error
}

// DialManager tries the supplied msgr2 addresses in order with this daemon's
// tickets. The context bounds setup only. The caller owns Close and any reconnect.
// If Daemon.Close interrupts setup, the error matches messenger.ErrClosed.
func (o *Daemon) DialManager(ctx context.Context, dial presence.ManagerDial) (ManagerSession, error) {
	role := daemoncore.ManagerRole[ControlMessage]{Name: strconv.FormatInt(int64(o.id), 10), Identity: policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(o.id), Addresses: o.role.public, Supported: policy.OSDMgrFeatures, Required: policy.OSDPeerRequiredFeatures}, Expire: osdPeerExpired, Generation: func() uint64 { return o.generations.Add(1) }, Receive: o.managerDelivery}
	session, err := daemoncore.DialManager(ctx, o.core, role, dial)
	if err != nil {
		return nil, err
	}
	return &managerSession{session}, nil
}
func (o *Daemon) managerDelivery(gen uint64, limit uint32) daemoncore.Delivery {
	return daemoncore.QueueDelivery(o.role.maxInboundBytes, func(msg message.Message) (ControlMessage, error) {
		return decodeOSDControl(msg, uint8(ceph.EntityTypeMgr), gen, limit)
	}, func() error { return ErrInboundOverflow })
}

type managerSession struct {
	*daemoncore.ManagerSession[ControlMessage]
}

func (m *managerSession) SendPGStats(ctx context.Context, s cephmgr.PGStatsData) error {
	msg, err := mgr.EncodePGStatsRaw(s, m.Limit())
	return daemoncore.SendManager(m.ManagerSession, ctx, msg, err)
}
