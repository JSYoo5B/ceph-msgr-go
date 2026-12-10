package cephmsgr

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD role public acceptor (internal/osdrole, "Part 1", required scope 1,
// and "Messengers, directions and session policies"). A stock OSD serves
// ms_public at its public address and ms_cluster at its cluster address
// (ceph/ceph/blob/v20.2.4/src/ceph_osd.cc). ListenPeers serves ms_public
// for this daemon: it verifies each peer's CephX OSD service authorizer
// against the daemon's rotating OSD service secrets by exact secret ID,
// exchanges CLIENT_IDENT and SERVER_IDENT, runs the consumer's Authorize on
// the identified peer and only then publishes the session, with the
// ticket's identity and caps and the negotiated features beside it.
// ms_cluster is the lossless OSD cluster messenger, OSDDaemon.Cluster
// (osd_cluster.go); ListenPeers refuses OSDMessengerCluster.
//
// Admitted peers and masks: clients and OSD objecter peers (a stock OSD's
// default stateless_registered_server(0) policy). Both are offered
// OSDPublicFeatures and required to have only MSG_ADDR2. A client's numeric
// name must be its ticket's global ID; an OSD's is reported beside its
// ticket's osd.<id> as on heartbeat sessions. Other entity types (an MDS or
// MGR objecter) have no identity binding in the library and are refused.
//
// Session policy: a stateless server, the stock public policy for clients
// and OSD objecter peers. SERVER_IDENT carries flag LOSSY, a
// SESSION_RECONNECT is answered with SESSION_RESET, and a session's loss
// ends it without resumption.
//
// Messages. Every inbound message is delivered in order with its header
// and owned copies of its segments, bounded by MaxInboundBytes as on the
// MON session, and the library sends nothing on its own: no reply, no map
// share, no ack. Part 4 also decodes the client operation traffic
// (osd_client_traffic.go).

// OSDMessenger names the public or cluster messenger of an OSD.
type OSDMessenger uint8

const (
	// OSDMessengerPublic is ms_public, at the public address.
	OSDMessengerPublic OSDMessenger = 1
	// OSDMessengerCluster is ms_cluster, at the cluster address.
	OSDMessengerCluster OSDMessenger = 2
)

func (m OSDMessenger) String() string {
	switch m {
	case OSDMessengerPublic:
		return "public"
	case OSDMessengerCluster:
		return "cluster"
	}
	return "messenger" + strconv.Itoa(int(m))
}

// OSDPeerIdentity is what one accepted public or cluster session
// established.
type OSDPeerIdentity struct {
	Messenger OSDMessenger
	// Generation is the SERVER_IDENT global sequence; the Authorize hook
	// sees 0, because none is allocated before admission.
	Generation uint64
	// PeerType is the HELLO entity type (CLIENT or OSD), which the ticket's
	// entity type must equal. PeerID is the CLIENT_IDENT numeric name.
	// IdentityBound reports that it names the ticket's entity: always for a
	// client (its global ID, refused otherwise), and for an OSD only when
	// the ticket is osd.<PeerID>.
	PeerType      uint8
	PeerID        uint64
	IdentityBound bool
	// Ticket fields.
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// CLIENT_IDENT fields.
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

func (id OSDPeerIdentity) clone() OSDPeerIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

// OSDPeerSession is one accepted public session. Its methods are safe for
// concurrent use.
type OSDPeerSession struct {
	peer     *osdPeer
	identity OSDPeerIdentity
}

func (s *OSDPeerSession) osdPeerOf() *osdPeer { return s.peer }

// Identity returns the session's identity; its slices are copies.
func (s *OSDPeerSession) Identity() OSDPeerIdentity { return s.identity.clone() }

// Done is closed once the session has ended; Err is then its cause.
func (s *OSDPeerSession) Done() <-chan struct{} { return s.peer.session.Done() }
func (s *OSDPeerSession) Err() error            { return s.peer.session.Err() }

// Next returns the oldest undelivered inbound message with its raw
// segments (Peer is the PeerType). On a public session an MOSDOp, an
// MOSDBackoff or an MCommand also sets ClientOp, Backoff or Command
// (osd_client_traffic.go), and a message that fails its decoder ends the
// session; any other message has no decoded field set. After the session ended and its queue drained it
// returns ErrOSDPeerExpired with the cause. ctx bounds only this wait.
func (s *OSDPeerSession) Next(ctx context.Context) (OSDControlMessage, error) {
	return s.peer.next(ctx)
}

// Close ends the session and joins its workers. The peer sees a connection
// reset.
func (s *OSDPeerSession) Close() error { return s.peer.close() }

// OSDPeerListenerOptions configures OSDDaemon.ListenPeers.
type OSDPeerListenerOptions struct {
	// Listener is the consumer's bound socket; the listener owns it.
	Listener  net.Listener
	Messenger OSDMessenger
	// Addresses is the address vector this messenger advertises, the
	// public addresses of the consumer's boot. A peer's
	// CLIENT_IDENT target must belong to it.
	Addresses      []OSDAddress
	ConnectionMode messenger.ConnectionMode
	// Authorize admits or refuses each authenticated and identified peer
	// (deny by default). A stock OSD refuses a ticket with empty or
	// unparsable caps (OSD::ms_handle_fast_authentication); the caps
	// grammar is the consumer's, Caps carries them as received.
	Authorize func(context.Context, OSDPeerIdentity) error
	// Bounds and timeouts as on OSDHeartbeatListenerOptions.
	MaxHandshakes     int
	MaxPeers          int
	MaxPendingPeers   int
	HandshakeTimeout  time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
}

// OSDPeerListenerState is a local snapshot.
type OSDPeerListenerState struct {
	Closed     bool
	Err        error
	Messenger  OSDMessenger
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

// OSDPeerListener accepts public sessions. Its methods are safe
// for concurrent use; the daemon's Close or failure closes it.
type OSDPeerListener struct {
	*osdAcceptor[*OSDPeerSession, OSDPeerIdentity]
	options OSDPeerListenerOptions
}

// ListenPeers starts accepting public sessions (options.Messenger
// OSDMessengerPublic; the cluster messenger is OSDDaemon.Cluster) as this
// OSD on options.Listener, with SERVER_IDENT numeric name <id> and the advertised
// address vector. A peer's authorizer verifies only once WaitRotatingKeys
// has returned a set holding its ticket's secret ID.
func (o *OSDDaemon) ListenPeers(options OSDPeerListenerOptions) (*OSDPeerListener, error) {
	if options.Listener == nil {
		return nil, errors.New("ceph: OSD peer listener requires a bound listener")
	}
	fail := func(err error) (*OSDPeerListener, error) {
		options.Listener.Close()
		return nil, err
	}
	var peers map[uint8]messenger.AcceptPeerFeatures
	switch options.Messenger {
	case OSDMessengerPublic:
		offer := messenger.AcceptPeerFeatures{Supported: policy.OSDPublicFeatures, Required: messenger.RequiredFeatures}
		peers = map[uint8]messenger.AcceptPeerFeatures{uint8(ceph.EntityTypeClient): offer, uint8(ceph.EntityTypeOSD): offer}
	case OSDMessengerCluster:
		return fail(errors.New("ceph: the OSD cluster messenger is lossless; use OSDDaemon.Cluster"))
	default:
		return fail(errors.New("ceph: unknown OSD messenger"))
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
	if err := limits.resolve(d, options.Messenger.String()); err != nil {
		return fail(err)
	}
	l := &OSDPeerListener{options: options}
	a := &osdAcceptor[*OSDPeerSession, OSDPeerIdentity]{
		daemon: o, limits: limits, listener: options.Listener, what: options.Messenger.String(),
		public: true,
		policy: messenger.AcceptPolicy{
			Self: uint8(ceph.EntityTypeOSD), ServerID: uint64(o.id), Addresses: options.Addresses,
			Peers: peers, Mode: mode,
			Verifier:       policy.ServiceVerifier(ceph.EntityTypeOSD, o.rotatingKey),
			HandshakeLimit: min(64<<10, limits.MaxFrameSize), MessageLimit: limits.MaxFrameSize,
			GlobalSeq: d.NextGlobalSeq, CheckIdentity: policy.CheckIdentity(true),
		},
		identify: l.identity,
		admit:    checkOSDPeerID,
		publish: func(p *osdPeer, id OSDPeerIdentity) *OSDPeerSession {
			return &OSDPeerSession{peer: p, identity: id}
		},
	}
	if options.Authorize != nil {
		a.authorize = func(ctx context.Context, id OSDPeerIdentity) error {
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

func (l *OSDPeerListener) identity(peer messenger.AcceptedPeer, local, remote netip.AddrPort) OSDPeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	return OSDPeerIdentity{
		Messenger: l.options.Messenger, Generation: peer.ServerGlobalSeq,
		PeerType: peer.PeerType, PeerID: peer.PeerID, IdentityBound: policy.IdentityBound(peer),
		Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps},
		Addresses: slices.Clone(peer.Addresses), Target: peer.Target, PeerGlobalSeq: peer.PeerGlobalSeq,
		PeerSupported: peer.PeerSupported, PeerRequired: peer.PeerRequired, PeerFlags: peer.PeerFlags,
		Features: peer.Features, ConnectionMode: l.options.ConnectionMode, Local: local, Remote: remote,
	}
}

// Accept returns the next published session in publication order, with
// Listener.Accept's cancellation and terminal semantics.
func (l *OSDPeerListener) Accept(ctx context.Context) (*OSDPeerSession, error) {
	return l.accept(ctx)
}

// NextRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, blocking under ctx for one. Only the latest 32
// records are kept.
func (l *OSDPeerListener) NextRefusal(ctx context.Context, after uint64) (OSDListenerRefusal, error) {
	return l.nextRefusal(ctx, after)
}

// State returns a local snapshot.
func (l *OSDPeerListener) State() OSDPeerListenerState {
	c := l.counts()
	return OSDPeerListenerState{
		Closed: c.Closed, Err: c.Err, Messenger: l.options.Messenger, Bound: c.Bound,
		Advertised: slices.Clone(l.options.Addresses), Handshakes: c.Handshakes, Peers: c.Peers,
		Pending: c.Pending, Accepted: c.Accepted, Refused: c.Refused, Failed: c.Failed, Recent: c.Recent,
	}
}

// Close is idempotent: it closes the listener, every handshake and every
// published session, accepted or not, and joins their workers.
func (l *OSDPeerListener) Close() error { return l.close() }
