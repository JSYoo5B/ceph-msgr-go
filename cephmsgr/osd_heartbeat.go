package cephmsgr

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD role heartbeat channels (ceph/ceph/blob/v20.2.4/src/osd/OSD.cc
// heartbeat, handle_osd_ping, _add_heartbeat_peer; ceph_osd.cc messenger
// policies). A stock OSD runs four heartbeat messengers: back and front
// servers bound to the addresses it boots with as hb_back_addrs and
// hb_front_addrs (stateless_server(0) for OSD peers), and back and front
// clients (lossy_client(0)) that connect to each peer's hb_back_addrs and
// hb_front_addrs from its OSDMap entry. The back channel runs on the
// cluster network, the front channel on the public network.
//
// DialHeartbeat is a client channel and ListenHeartbeat a server channel.
// Both authenticate with CephX OSD service authorizers: the dialer presents
// one from the daemon's tickets, and the listener verifies each peer's
// against the daemon's rotating OSD service secrets by exact secret ID, as
// a stock OSD verifies a heartbeat peer. Every session records its channel
// (back or front), the endpoint it runs on, the peer's presented identity
// and whether that identity is bound to its ticket.
//
// Identity. A stock OSD takes a heartbeat peer's ID from the CLIENT_IDENT
// numeric name, not from the ticket (OSD::handle_osd_ping uses
// m->get_source().num()); its ticket proves only that the peer holds an OSD
// identity. An accepted session therefore reports that name as PeerID and,
// separately, the ticket's entity and IdentityBound, true only when the two
// agree; a dialed session requires SERVER_IDENT to name the expected OSD ID.
// What a mismatch means is the consumer's decision.
//
// Observations only. The library sends MOSDPing only when the consumer asks
// (SendPing), answers nothing (a stock OSD answers PING with PING_REPLY or
// YOU_DIED; that is the consumer's), keeps no grace timers and never
// decides that a peer failed: it reports session ends and delivers every
// received MOSDPing decoded, with the stamps as received. A session is
// lossy: its loss ends it and nothing is resumed; a stock peer reconnects
// as a new session with a new Generation.

// OSDHeartbeatChannel names a heartbeat network.
type OSDHeartbeatChannel uint8

const (
	// OSDHeartbeatBack is the cluster-network channel (hb_back_addrs).
	OSDHeartbeatBack OSDHeartbeatChannel = 1
	// OSDHeartbeatFront is the public-network channel (hb_front_addrs).
	OSDHeartbeatFront OSDHeartbeatChannel = 2
)

func (c OSDHeartbeatChannel) String() string {
	switch c {
	case OSDHeartbeatBack:
		return "back"
	case OSDHeartbeatFront:
		return "front"
	}
	return "channel" + strconv.Itoa(int(c))
}

// MOSDPing wire form and ops, shared with internal/proto/osd osd_ping.go.
type (
	OSDPing     = osdproto.OSDPing
	OSDPingSpan = osdproto.Span
)

const (
	OSDPingOpHeartbeat      = osdproto.OSDPingHeartbeat
	OSDPingOpStartHeartbeat = osdproto.OSDPingStartHeartbeat
	OSDPingOpYouDied        = osdproto.OSDPingYouDied
	OSDPingOpStopHeartbeat  = osdproto.OSDPingStopHeartbeat
	OSDPingOpPing           = osdproto.OSDPingPing
	OSDPingOpReply          = osdproto.OSDPingReply
)

// OSDHeartbeatPadding is the MOSDPing padding a stock OSD writes for its
// osd_heartbeat_min_size.
func OSDHeartbeatPadding(minMessageSize uint32) uint32 {
	return osdproto.OSDPingPadding(minMessageSize)
}

// OSDHeartbeatIdentity is what one heartbeat session established.
type OSDHeartbeatIdentity struct {
	Channel OSDHeartbeatChannel
	// Accepted is true for a session a listener accepted, false for a
	// dialed one.
	Accepted bool
	// Generation is the SERVER_IDENT global sequence of an accepted session
	// and the daemon's local dial count of a dialed one.
	Generation uint64
	// PeerID is the peer's presented numeric name: CLIENT_IDENT of an
	// accepted peer, SERVER_IDENT (required to be the dialed ID) of a
	// dialed one. IdentityBound reports that an accepted peer's ticket names
	// osd.<PeerID>; it is false for a dialed session, whose peer proved only
	// that it holds the OSD service secret.
	PeerID        int32
	IdentityBound bool
	// Ticket fields of an accepted peer.
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// CLIENT_IDENT fields of an accepted peer.
	Addresses     []OSDAddress
	Target        OSDAddress
	PeerGlobalSeq uint64
	PeerSupported uint64
	PeerRequired  uint64
	PeerFlags     uint64
	// Features are the negotiated features. Local and Remote are the
	// socket endpoints.
	Features       uint64
	ConnectionMode messenger.ConnectionMode
	Local, Remote  netip.AddrPort
}

func (id OSDHeartbeatIdentity) clone() OSDHeartbeatIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

// OSDHeartbeatSession is one heartbeat session. Its methods are safe for
// concurrent use.
type OSDHeartbeatSession struct {
	peer     *osdPeer
	identity OSDHeartbeatIdentity
}

func (h *OSDHeartbeatSession) osdPeerOf() *osdPeer { return h.peer }

// Identity returns the session's identity; its slices are copies.
func (h *OSDHeartbeatSession) Identity() OSDHeartbeatIdentity { return h.identity.clone() }

// Done is closed once the session has ended; Err is then its cause.
func (h *OSDHeartbeatSession) Done() <-chan struct{} { return h.peer.session.Done() }
func (h *OSDHeartbeatSession) Err() error            { return h.peer.session.Err() }

// Next returns the oldest undelivered inbound message (Peer is OSD; a
// MOSDPing 5/4 is decoded into Ping, and one that does not decode ends the
// session). After the session ended and its queue drained it returns
// ErrOSDPeerExpired with the cause. ctx bounds only this wait.
func (h *OSDHeartbeatSession) Next(ctx context.Context) (OSDControlMessage, error) {
	return h.peer.next(ctx)
}

// SendPing sends p as MOSDPing 5/4, every field as given.
func (h *OSDHeartbeatSession) SendPing(ctx context.Context, p OSDPing) error {
	message, err := osdproto.EncodeOSDPing(p, h.peer.limit)
	return h.peer.send(ctx, message, err)
}

// Close ends the session and joins its workers. A stock peer sees a
// connection reset.
func (h *OSDHeartbeatSession) Close() error { return h.peer.close() }

func endpointOf(a net.Addr) netip.AddrPort {
	if tcp, ok := a.(*net.TCPAddr); ok {
		endpoint := tcp.AddrPort()
		return netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port())
	}
	return netip.AddrPort{}
}

// DialHeartbeat opens a client heartbeat session on channel to OSD peerID
// at address (one of the peer's hb_back_addrs or hb_front_addrs),
// presenting self as CLIENT_IDENT address vector (a stock heartbeat client
// presents its unbound messenger's learned address). ctx bounds setup only.
func (o *OSDDaemon) DialHeartbeat(ctx context.Context, channel OSDHeartbeatChannel, peerID int32, address OSDAddress, self []OSDAddress) (*OSDHeartbeatSession, error) {
	if channel != OSDHeartbeatBack && channel != OSDHeartbeatFront {
		return nil, errors.New("ceph: unknown heartbeat channel")
	}
	if peerID < 0 {
		return nil, errors.New("ceph: a heartbeat peer needs an OSD ID")
	}
	if len(self) == 0 || len(self) > 16 {
		return nil, errors.New("ceph: a heartbeat client needs 1 to 16 presented addresses")
	}
	for _, a := range self {
		if (a.Type != 1 && a.Type != 2) || !a.Endpoint.IsValid() {
			return nil, errors.New("ceph: a presented heartbeat address needs type 1 or 2 and an endpoint")
		}
	}
	identity := policy.DaemonIdentity{EntityType: uint8(ceph.EntityTypeOSD), ID: uint64(o.id), Addresses: self, Supported: policy.OSDHeartbeatFeatures, Required: messenger.RequiredFeatures}
	p, err := o.dialPeer(ctx, address, uint8(ceph.EntityTypeOSD), uint64(peerID), ceph.EntityTypeOSD, identity)
	if err != nil {
		return nil, err
	}
	conn := p.session
	h := &OSDHeartbeatSession{peer: p, identity: OSDHeartbeatIdentity{
		Channel: channel, Generation: p.generation, PeerID: peerID, Features: p.features,
		ConnectionMode: connect.Mode(o.core.Options().ConnectionMode), Remote: endpointOf(conn.RemoteAddr()), Local: endpointOf(conn.LocalAddr()),
		Target: address,
	}}
	return h, nil
}

// OSDHeartbeatListenerOptions configures OSDDaemon.ListenHeartbeat.
type OSDHeartbeatListenerOptions struct {
	// Listener is the consumer's bound socket; the listener owns it.
	Listener net.Listener
	Channel  OSDHeartbeatChannel
	// Addresses is the address vector this channel advertises, the
	// hb_back_addrs or hb_front_addrs of the consumer's boot. A peer's
	// CLIENT_IDENT target must belong to it.
	Addresses      []OSDAddress
	ConnectionMode messenger.ConnectionMode
	// Authorize admits or refuses each authenticated OSD peer (deny by
	// default). A stock OSD refuses a ticket with empty or unparsable caps
	// (OSD::ms_handle_fast_authentication); the caps grammar is the
	// consumer's, Caps carries them as received.
	Authorize func(context.Context, OSDHeartbeatIdentity) error
	// MaxHandshakes (default 16), MaxPeers (default 256) and
	// MaxPendingPeers (default min(16, MaxPeers)) bound concurrent work as
	// on ListenerOptions. HandshakeTimeout defaults to 10s; keepalive and
	// frame limits default to the daemon's.
	MaxHandshakes     int
	MaxPeers          int
	MaxPendingPeers   int
	HandshakeTimeout  time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
}

// OSDHeartbeatListenerState is a local snapshot.
type OSDHeartbeatListenerState struct {
	Closed     bool
	Err        error
	Channel    OSDHeartbeatChannel
	Bound      net.Addr
	Advertised []OSDAddress
	Handshakes int
	Peers      int
	Pending    int
	Accepted   uint64
	Refused    uint64
	Failed     uint64
	Recent     []OSDListenerRefusal
}

// OSDHeartbeatListener accepts heartbeat sessions from OSD peers on one
// channel. Its methods are safe for concurrent use; the daemon's Close or
// failure closes it.
type OSDHeartbeatListener struct {
	*osdAcceptor[*OSDHeartbeatSession, OSDHeartbeatIdentity]
	options OSDHeartbeatListenerOptions
}

// ListenHeartbeat starts accepting heartbeat sessions as this OSD on
// options.Listener. Only OSD peers are admitted (HELLO of another entity
// type is refused), with SERVER_IDENT numeric name <id>, the advertised
// address vector, the stateless_server(0) masks and flag LOSSY. A peer's
// authorizer verifies only once WaitRotatingKeys has returned a set holding
// its ticket's secret ID.
func (o *OSDDaemon) ListenHeartbeat(options OSDHeartbeatListenerOptions) (*OSDHeartbeatListener, error) {
	if options.Listener == nil {
		return nil, errors.New("ceph: heartbeat listener requires a bound listener")
	}
	fail := func(err error) (*OSDHeartbeatListener, error) {
		options.Listener.Close()
		return nil, err
	}
	if options.Channel != OSDHeartbeatBack && options.Channel != OSDHeartbeatFront {
		return fail(errors.New("ceph: unknown heartbeat channel"))
	}
	mode := connect.Mode(options.ConnectionMode)
	if mode == 0 {
		return fail(errors.New("ceph: invalid connection mode"))
	}
	if err := checkOSDAddresses(options.Addresses); err != nil {
		return fail(err)
	}
	options.Addresses = slices.Clone(options.Addresses)
	limits := osdListenerLimits{MaxHandshakes: options.MaxHandshakes, MaxPeers: options.MaxPeers, MaxPendingPeers: options.MaxPendingPeers,
		HandshakeTimeout: options.HandshakeTimeout, KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout, MaxFrameSize: options.MaxFrameSize}
	d := o.core
	if err := limits.resolve(d, "heartbeat"); err != nil {
		return fail(err)
	}
	l := &OSDHeartbeatListener{options: options}
	a := &osdAcceptor[*OSDHeartbeatSession, OSDHeartbeatIdentity]{
		daemon: o, limits: limits, listener: options.Listener, what: "heartbeat",
		policy: messenger.AcceptPolicy{
			Self: uint8(ceph.EntityTypeOSD), ServerID: uint64(o.id), Addresses: options.Addresses,
			Peers:          map[uint8]messenger.AcceptPeerFeatures{uint8(ceph.EntityTypeOSD): {Supported: policy.OSDHeartbeatFeatures, Required: messenger.RequiredFeatures}},
			Mode:           mode,
			Verifier:       policy.ServiceVerifier(ceph.EntityTypeOSD, o.rotatingKey),
			HandshakeLimit: min(64<<10, limits.MaxFrameSize), MessageLimit: limits.MaxFrameSize,
			GlobalSeq: d.NextGlobalSeq, CheckIdentity: policy.CheckIdentity(true),
		},
		identify: l.identity,
		admit:    checkOSDPeerID,
		publish: func(p *osdPeer, id OSDHeartbeatIdentity) *OSDHeartbeatSession {
			return &OSDHeartbeatSession{peer: p, identity: id}
		},
	}
	if options.Authorize != nil {
		// The hook sees no Generation: none is allocated before admission.
		a.authorize = func(ctx context.Context, id OSDHeartbeatIdentity) error {
			id.Generation = 0
			return options.Authorize(ctx, id)
		}
	}
	a.init()
	l.osdAcceptor = a
	a.acceptor = presence.Acceptor{Start: a.start, Shutdown: a.shutdown, Close: l.Close}
	if !d.Publish(&a.acceptor) {
		a.cancel()
		return fail(messenger.ErrClosed)
	}
	return l, nil
}

// checkOSDPeerID refuses an OSD peer whose presented numeric name is not
// an OSD ID (int32, osd/osd_types.h).
func checkOSDPeerID(peer messenger.AcceptedPeer) error {
	if peer.PeerType == uint8(ceph.EntityTypeOSD) && peer.PeerID > 1<<31-1 {
		return errors.New("ceph: OSD peer ID is not an OSD ID")
	}
	return nil
}

func (l *OSDHeartbeatListener) identity(peer messenger.AcceptedPeer, local, remote netip.AddrPort) OSDHeartbeatIdentity {
	t := policy.PeerTicket(peer.Auth)
	return OSDHeartbeatIdentity{
		Channel: l.options.Channel, Accepted: true, Generation: peer.ServerGlobalSeq,
		PeerID: int32(peer.PeerID), IdentityBound: policy.IdentityBound(peer),
		Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps},
		Addresses: slices.Clone(peer.Addresses), Target: peer.Target, PeerGlobalSeq: peer.PeerGlobalSeq,
		PeerSupported: peer.PeerSupported, PeerRequired: peer.PeerRequired, PeerFlags: peer.PeerFlags,
		Features: peer.Features, ConnectionMode: connect.Mode(l.options.ConnectionMode), Local: local, Remote: remote,
	}
}

// Accept returns the next published session in publication order, with
// Listener.Accept's cancellation and terminal semantics.
func (l *OSDHeartbeatListener) Accept(ctx context.Context) (*OSDHeartbeatSession, error) {
	return l.accept(ctx)
}

// NextRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, blocking under ctx for one. Only the latest 32
// records are kept.
func (l *OSDHeartbeatListener) NextRefusal(ctx context.Context, after uint64) (OSDListenerRefusal, error) {
	return l.nextRefusal(ctx, after)
}

// State returns a local snapshot.
func (l *OSDHeartbeatListener) State() OSDHeartbeatListenerState {
	c := l.counts()
	return OSDHeartbeatListenerState{
		Closed: c.Closed, Err: c.Err, Channel: l.options.Channel, Bound: c.Bound,
		Advertised: slices.Clone(l.options.Addresses), Handshakes: c.Handshakes, Peers: c.Peers,
		Pending: c.Pending, Accepted: c.Accepted, Refused: c.Refused, Failed: c.Failed, Recent: c.Recent,
	}
}

// Close is idempotent: it closes the listener, every handshake and every
// published session, accepted or not, and joins their workers.
func (l *OSDHeartbeatListener) Close() error { return l.close() }
