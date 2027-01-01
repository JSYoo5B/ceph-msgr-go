package osd

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net"
	"net/netip"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrPeerDenied is the cause recorded for a peer the Authorize hook of
// an OSD-role listener refused, or every peer when no hook is set.
var ErrPeerDenied = errors.New("ceph: OSD role peer not authorized")

// osdListenerLimits are the bounds and timeouts every OSD-role listener
// takes, with presence.ListenerOptions' meanings.
type osdListenerLimits struct {
	MaxHandshakes, MaxPeers, MaxPendingPeers int
	HandshakeTimeout                         time.Duration
	KeepaliveInterval, KeepaliveTimeout      time.Duration
	MaxFrameSize                             uint32
}

// resolve applies the defaults and checks the bounds.
func (l *osdListenerLimits) resolve(d *daemoncore.Daemon) error {
	bounds := daemoncore.Bounds{
		Handshakes: &l.MaxHandshakes, Peers: &l.MaxPeers, Pending: &l.MaxPendingPeers,
		Handshake: &l.HandshakeTimeout, Interval: &l.KeepaliveInterval, Timeout: &l.KeepaliveTimeout,
		Frame: &l.MaxFrameSize,
	}
	return bounds.Resolve(d.Options())
}

// osdListener binds role-specific authorization and message decoding
// to the shared stateless listener lifetime.
type osdListener[S comparable, I any] struct {
	what      string
	public    bool
	peers     map[uint8]messenger.AcceptPeerFeatures
	identify  func(messenger.AcceptedPeer, netip.AddrPort, netip.AddrPort) I
	authorize func(context.Context, I) error
	publish   func(*osdPeer, I) S
}

func (a osdListener[S, I]) listen(o *Daemon, socket net.Listener, addresses []ceph.Address, mode messenger.ConnectionMode, limits osdListenerLimits) (*daemoncore.Stateless[S], error) {
	if mode == 0 {
		return nil, errors.New("ceph: invalid connection mode")
	}
	if err := checkOSDAddresses(addresses); err != nil {
		return nil, err
	}
	if err := limits.resolve(o.core); err != nil {
		return nil, err
	}
	accept := messenger.AcceptPolicy{
		Self: uint8(ceph.EntityTypeOSD), ServerID: uint64(o.id), Addresses: addresses,
		Peers: a.peers, Compression: o.osdPeerCompression(), Mode: mode,
		Verifier:       policy.ServiceVerifier(ceph.EntityTypeOSD, o.rotatingKey),
		HandshakeLimit: min(64<<10, limits.MaxFrameSize), MessageLimit: limits.MaxFrameSize,
		GlobalSeq: o.core.NextGlobalSeq, CheckIdentity: policy.CheckIdentity(policy.ReportOSD), Timeout: limits.HandshakeTimeout,
	}
	listener := daemoncore.NewStateless(daemoncore.StatelessConfig[S]{
		Listener: socket, Policy: accept, MaxHandshakes: limits.MaxHandshakes, MaxPeers: limits.MaxPeers, MaxPendingPeers: limits.MaxPendingPeers,
		LimitError: fmt.Errorf("%w: %s", presence.ErrPeerLimit, a.what),
		Authorize: func(ctx context.Context, peer messenger.AcceptedPeer, info daemoncore.Connection) error {
			if err := checkOSDPeerID(peer); err != nil {
				return err
			}
			if a.authorize == nil {
				return ErrPeerDenied
			}
			peer.ServerGlobalSeq = 0
			if err := a.authorize(ctx, a.identify(peer, info.Local, info.Remote)); err != nil {
				return fmt.Errorf("%w: %w", ErrPeerDenied, err)
			}
			return nil
		},
		Bind: func(tr *messenger.Transport, peer messenger.AcceptedPeer, info daemoncore.Connection) (S, *messenger.Session) {
			p := &osdPeer{inbound: daemon.NewQueue[ControlMessage](o.role.maxInboundBytes), peer: peer.PeerType, generation: peer.ServerGlobalSeq,
				features: peer.Features, compression: tr.Compression, limit: limits.MaxFrameSize, public: a.public, peerID: peer.PeerID}
			p.session = messenger.New(tr, messenger.Config{WriteTimeout: limits.HandshakeTimeout, KeepaliveInterval: limits.KeepaliveInterval,
				KeepaliveTimeout: limits.KeepaliveTimeout, OnMessage: p.receive})
			return a.publish(p, a.identify(peer, info.Local, info.Remote)), p.session
		},
	})
	if err := listener.Register(o.core.Register); err != nil {
		return nil, err
	}
	return listener, nil
}
