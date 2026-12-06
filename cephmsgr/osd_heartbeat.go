package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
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

// MOSDPing wire form and ops, shared with internal/msgr osd_ping.go.
type (
	OSDPing     = msgr.OSDPing
	OSDPingSpan = msgr.Span
)

const (
	OSDPingOpHeartbeat      = msgr.OSDPingHeartbeat
	OSDPingOpStartHeartbeat = msgr.OSDPingStartHeartbeat
	OSDPingOpYouDied        = msgr.OSDPingYouDied
	OSDPingOpStopHeartbeat  = msgr.OSDPingStopHeartbeat
	OSDPingOpPing           = msgr.OSDPingPing
	OSDPingOpReply          = msgr.OSDPingReply
)

// OSDHeartbeatPadding is the MOSDPing padding a stock OSD writes for its
// osd_heartbeat_min_size.
func OSDHeartbeatPadding(minMessageSize uint32) uint32 { return msgr.OSDPingPadding(minMessageSize) }

// ErrOSDHeartbeatDenied is the cause recorded for a peer the Authorize hook
// refused, or every peer when no hook is set.
var ErrOSDHeartbeatDenied = errors.New("ceph: OSD heartbeat peer not authorized")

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
	Caps          MgrPeerCaps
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
	ConnectionMode ConnectionMode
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
	message, err := msgr.EncodeOSDPing(p, h.peer.limit)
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
	identity := session.DaemonIdentity{EntityType: entityOSD, ID: uint64(o.id), Addresses: self, Supported: session.OSDHeartbeatFeatures, Required: session.RequiredFeatures}
	p, err := o.dialPeer(ctx, address, entityOSD, uint64(peerID), cephx.ServiceOSD, identity)
	if err != nil {
		return nil, err
	}
	conn := p.session
	h := &OSDHeartbeatSession{peer: p, identity: OSDHeartbeatIdentity{
		Channel: channel, Generation: p.generation, PeerID: peerID, Features: p.features,
		ConnectionMode: o.core.options.ConnectionMode, Remote: endpointOf(conn.RemoteAddr()), Local: endpointOf(conn.LocalAddr()),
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
	ConnectionMode ConnectionMode
	// Authorize admits or refuses each authenticated OSD peer (deny by
	// default). A stock OSD refuses a ticket with empty or unparsable caps
	// (OSD::ms_handle_fast_authentication); the caps grammar is the
	// consumer's, Caps carries them as received.
	Authorize func(context.Context, OSDHeartbeatIdentity) error
	// MaxHandshakes (default 16), MaxPeers (default 256) and
	// MaxPendingPeers (default min(16, MaxPeers)) bound concurrent work as
	// on MgrListenerOptions. HandshakeTimeout defaults to 10s; keepalive and
	// frame limits default to the daemon's.
	MaxHandshakes     int
	MaxPeers          int
	MaxPendingPeers   int
	HandshakeTimeout  time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
}

// OSDHeartbeatRefusal records one connection that was not published.
type OSDHeartbeatRefusal struct {
	Sequence uint64
	Time     time.Time
	Remote   netip.AddrPort
	Stage    string
	Refused  bool
	Reason   string
	Entity   string
	Err      error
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
	Recent     []OSDHeartbeatRefusal
}

// OSDHeartbeatListener accepts heartbeat sessions from OSD peers on one
// channel. Its methods are safe for concurrent use; the daemon's Close or
// failure closes it.
type OSDHeartbeatListener struct {
	daemon   *OSDDaemon
	options  OSDHeartbeatListenerOptions
	listener net.Listener
	policy   session.AcceptPolicy
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu         sync.Mutex
	changed    chan struct{}
	closed     bool
	failure    error
	handshakes int
	reserved   int
	peers      map[*OSDHeartbeatSession]struct{}
	pending    []*OSDHeartbeatSession
	accepted   uint64
	refused    uint64
	failed     uint64
	recent     []OSDHeartbeatRefusal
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
	mode := options.ConnectionMode.sessionMode()
	if mode == 0 {
		return fail(errors.New("ceph: invalid connection mode"))
	}
	if err := checkOSDAddresses(options.Addresses); err != nil {
		return fail(err)
	}
	options.Addresses = slices.Clone(options.Addresses)
	d := o.core
	for _, field := range []struct {
		value      *int
		def, limit int
		name       string
	}{{&options.MaxHandshakes, 16, 1024, "MaxHandshakes"}, {&options.MaxPeers, 256, 65536, "MaxPeers"}} {
		if *field.value == 0 {
			*field.value = field.def
		}
		if *field.value < 1 || *field.value > field.limit {
			return fail(fmt.Errorf("ceph: %s must be between 1 and %d", field.name, field.limit))
		}
	}
	if options.MaxPendingPeers == 0 {
		options.MaxPendingPeers = min(16, options.MaxPeers)
	}
	if options.MaxPendingPeers < 1 || options.MaxPendingPeers > options.MaxPeers {
		return fail(errors.New("ceph: MaxPendingPeers must be between 1 and MaxPeers"))
	}
	if options.HandshakeTimeout == 0 {
		options.HandshakeTimeout = 10 * time.Second
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = d.options.KeepaliveInterval
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = d.options.KeepaliveTimeout
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = d.options.MaxFrameSize
	}
	if options.HandshakeTimeout < 0 || options.KeepaliveInterval <= 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return fail(errors.New("ceph: invalid heartbeat listener timeouts"))
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return fail(errors.New("ceph: frame limit must be between 1 KiB and 1 GiB"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &OSDHeartbeatListener{daemon: o, options: options, listener: options.Listener, ctx: ctx, cancel: cancel, changed: make(chan struct{}), peers: make(map[*OSDHeartbeatSession]struct{})}
	l.policy = session.AcceptPolicy{
		Self: entityOSD, ServerID: uint64(o.id), Addresses: options.Addresses,
		Peers:   map[uint8]session.AcceptPeerFeatures{entityOSD: {Supported: session.OSDHeartbeatFeatures, Required: session.RequiredFeatures}},
		Mode:    mode,
		Service: cephx.ServiceOSD, Keys: o.rotatingKey,
		HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		GlobalSeq: d.nextGlobalSeq, ReportOSDIdentity: true,
	}
	if !d.publishListener(l) {
		cancel()
		return fail(ErrClosed)
	}
	return l, nil
}

func (l *OSDHeartbeatListener) signal() { close(l.changed); l.changed = make(chan struct{}) } // mu held

func (l *OSDHeartbeatListener) start() {
	l.wg.Add(1)
	go l.serve()
}

func (l *OSDHeartbeatListener) identity(peer session.AcceptedPeer, local, remote netip.AddrPort) OSDHeartbeatIdentity {
	t := peer.Ticket
	return OSDHeartbeatIdentity{
		Channel: l.options.Channel, Accepted: true, Generation: peer.ServerGlobalSeq,
		PeerID: int32(peer.PeerID), IdentityBound: peer.IdentityBound,
		Entity: entityName(t.EntityType, t.EntityID), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: MgrPeerCaps{AllowAll: t.AllowAll, Text: t.Caps},
		Addresses: slices.Clone(peer.Addresses), Target: peer.Target, PeerGlobalSeq: peer.PeerGlobalSeq,
		PeerSupported: peer.PeerSupported, PeerRequired: peer.PeerRequired, PeerFlags: peer.PeerFlags,
		Features: peer.Features, ConnectionMode: l.options.ConnectionMode, Local: local, Remote: remote,
	}
}

func (l *OSDHeartbeatListener) authorize(ctx context.Context, peer session.AcceptedPeer, local, remote netip.AddrPort, reserved *bool) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	if len(l.peers)+l.reserved >= l.options.MaxPeers || len(l.pending)+l.reserved >= l.options.MaxPendingPeers {
		l.mu.Unlock()
		return errors.New("ceph: heartbeat peer or pending-session limit reached")
	}
	l.reserved++
	*reserved = true
	l.mu.Unlock()
	if peer.PeerID > 1<<31-1 {
		return errors.New("ceph: heartbeat peer ID is not an OSD ID")
	}
	if l.options.Authorize == nil {
		return ErrOSDHeartbeatDenied
	}
	identity := l.identity(peer, local, remote)
	identity.Generation = 0
	if err := l.options.Authorize(ctx, identity); err != nil {
		return fmt.Errorf("%w: %w", ErrOSDHeartbeatDenied, err)
	}
	return nil
}

func (l *OSDHeartbeatListener) record(r OSDHeartbeatRefusal) { // mu held
	if r.Refused {
		l.refused++
	} else {
		l.failed++
	}
	r.Sequence = l.refused + l.failed
	l.recent = append(l.recent, r)
	if len(l.recent) > maxRecentRefusals {
		l.recent = slices.Delete(l.recent, 0, len(l.recent)-maxRecentRefusals)
	}
	l.signal()
}

func (l *OSDHeartbeatListener) serve() {
	defer l.wg.Done()
	for {
		conn, err := l.listener.Accept()
		if err != nil {
			l.mu.Lock()
			if !l.closed && l.failure == nil {
				l.failure = err
			}
			l.signal()
			l.mu.Unlock()
			l.cancel()
			return
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			conn.Close()
			return
		}
		if l.handshakes >= l.options.MaxHandshakes {
			l.record(OSDHeartbeatRefusal{Time: time.Now(), Remote: remoteOf(conn), Stage: "admission", Refused: true, Reason: "too many concurrent handshakes"})
			l.mu.Unlock()
			conn.Close()
			continue
		}
		l.handshakes++
		l.wg.Add(1)
		l.mu.Unlock()
		go l.handshake(conn)
	}
}

func (l *OSDHeartbeatListener) handshake(conn net.Conn) {
	defer l.wg.Done()
	remote, local := remoteOf(conn), endpointOf(conn.LocalAddr())
	policy := l.policy
	reserved := false
	policy.Authorize = func(ctx context.Context, peer session.AcceptedPeer) error {
		return l.authorize(ctx, peer, local, remote, &reserved)
	}
	transport, peer, err := session.Accept(l.ctx, conn, policy, l.options.HandshakeTimeout)
	l.mu.Lock()
	l.handshakes--
	if reserved {
		l.reserved--
	}
	if err == nil && l.closed {
		transport.Conn.Close()
		err = &session.AcceptError{Stage: "admission", Err: ErrClosed}
	}
	if err != nil {
		refusal := OSDHeartbeatRefusal{Time: time.Now(), Remote: remote, Reason: err.Error(), Err: err}
		var accept *session.AcceptError
		if errors.As(err, &accept) {
			refusal.Stage, refusal.Refused, refusal.Reason = string(accept.Stage), accept.Refused, accept.Err.Error()
		}
		if peer.Ticket.EntityID != "" {
			refusal.Entity = entityName(peer.Ticket.EntityType, peer.Ticket.EntityID)
		}
		l.record(refusal)
		l.mu.Unlock()
		return
	}
	d := l.daemon.core
	p := &osdPeer{daemon: l.daemon, inbound: newOSDInbound(d.osd.maxInboundBytes), peer: entityOSD, generation: peer.ServerGlobalSeq, features: peer.Features, limit: l.options.MaxFrameSize}
	config := session.Config{WriteTimeout: l.options.HandshakeTimeout, KeepaliveInterval: l.options.KeepaliveInterval, KeepaliveTimeout: l.options.KeepaliveTimeout, Inbound: true}
	p.session = session.New(transport, config, p.receive, func(error) {})
	h := &OSDHeartbeatSession{peer: p, identity: l.identity(peer, local, remote)}
	l.peers[h] = struct{}{}
	l.pending = append(l.pending, h)
	l.accepted++
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		<-p.session.Done()
		p.session.Wait()
		l.mu.Lock()
		delete(l.peers, h)
		l.signal()
		l.mu.Unlock()
	}()
	p.session.Start()
	l.signal()
	l.mu.Unlock()
}

// Accept returns the next published session in publication order, with
// MgrListener.Accept's cancellation and terminal semantics.
func (l *OSDHeartbeatListener) Accept(ctx context.Context) (*OSDHeartbeatSession, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		done := ctx.Done()
		l.mu.Lock()
		if signaled(done) {
			l.mu.Unlock()
			return nil, ctx.Err()
		}
		if len(l.pending) > 0 {
			h := l.pending[0]
			l.pending = l.pending[1:]
			l.signal()
			l.mu.Unlock()
			return h, nil
		}
		err, changed := l.terminalLocked(), l.changed
		l.mu.Unlock()
		if err != nil {
			return nil, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (l *OSDHeartbeatListener) terminalLocked() error {
	if l.failure != nil {
		return l.failure
	}
	if l.closed {
		return ErrClosed
	}
	return nil
}

// NextRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, blocking under ctx for one. Only the latest 32
// records are kept.
func (l *OSDHeartbeatListener) NextRefusal(ctx context.Context, after uint64) (OSDHeartbeatRefusal, error) {
	for {
		l.mu.Lock()
		for _, r := range l.recent {
			if r.Sequence > after {
				l.mu.Unlock()
				return r, nil
			}
		}
		err, changed := l.terminalLocked(), l.changed
		l.mu.Unlock()
		if err != nil {
			return OSDHeartbeatRefusal{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return OSDHeartbeatRefusal{}, ctx.Err()
		}
	}
}

// State returns a local snapshot.
func (l *OSDHeartbeatListener) State() OSDHeartbeatListenerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return OSDHeartbeatListenerState{
		Closed: l.closed, Err: l.failure, Channel: l.options.Channel, Bound: l.listener.Addr(),
		Advertised: slices.Clone(l.options.Addresses), Handshakes: l.handshakes, Peers: len(l.peers),
		Pending: len(l.pending), Accepted: l.accepted, Refused: l.refused, Failed: l.failed, Recent: slices.Clone(l.recent),
	}
}

func (l *OSDHeartbeatListener) shutdown(cause error) {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		if l.failure == nil && cause != nil && !errors.Is(cause, ErrClosed) {
			l.failure = cause
		}
	}
	peers := make([]*OSDHeartbeatSession, 0, len(l.peers))
	for h := range l.peers {
		peers = append(peers, h)
	}
	l.signal()
	l.mu.Unlock()
	l.cancel()
	l.listener.Close()
	for _, h := range peers {
		h.peer.session.Fail(ErrClosed)
	}
}

// Close is idempotent: it closes the listener, every handshake and every
// published session, accepted or not, and joins their workers.
func (l *OSDHeartbeatListener) Close() error {
	l.shutdown(ErrClosed)
	l.wg.Wait()
	l.daemon.core.removeListener(l)
	return nil
}
