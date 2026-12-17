package osd

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD role public acceptor (daemon/osd, "Part 1", required scope 1,
// and "Messengers, directions and session policies"). A stock OSD serves
// ms_public at its public address and ms_cluster at its cluster address
// (ceph/ceph/blob/v20.2.4/src/ceph_osd.cc). ListenPeers serves ms_public
// for this daemon: it verifies each peer's CephX OSD service authorizer
// against the daemon's rotating OSD service secrets by exact secret ID,
// exchanges CLIENT_IDENT and SERVER_IDENT, runs the consumer's Authorize on
// the identified peer and only then publishes the session, with the
// ticket's identity and caps and the negotiated features beside it.
// ms_cluster is the lossless OSD cluster messenger, Daemon.Cluster.
// ListenPeers refuses MessengerCluster.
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
// Every inbound message is delivered in order with its header
// and owned copies of its segments, bounded by MaxInboundBytes as on the
// MON session, and the library sends nothing on its own: no reply, no map
// share, no ack. Part 4 also decodes the client operation traffic.

// MessengerKind names the public or cluster messenger of an OSD.
type MessengerKind uint8

const (
	// MessengerPublic is ms_public, at the public address.
	MessengerPublic MessengerKind = 1
	// MessengerCluster is ms_cluster, at the cluster address.
	MessengerCluster MessengerKind = 2
)

func (m MessengerKind) String() string {
	switch m {
	case MessengerPublic:
		return "public"
	case MessengerCluster:
		return "cluster"
	}
	return "messenger" + strconv.Itoa(int(m))
}

// PeerIdentity is what one accepted public session established. Cluster sessions
// use ClusterIdentity.
type PeerIdentity struct {
	Messenger MessengerKind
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
	// The ticket supplies the entity, IDs, expiration and capabilities.
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// CLIENT_IDENT supplies the addresses, target, sequence, masks and flags.
	Addresses     []ceph.Address
	Target        ceph.Address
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

func (id PeerIdentity) clone() PeerIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

// PeerSession is one accepted public session. Its methods are safe for
// concurrent use.
type PeerSession struct {
	peer     *osdPeer
	identity PeerIdentity
}

func (s *PeerSession) osdPeerOf() *osdPeer { return s.peer }

// Identity returns the session's identity; its slices are copies.
func (s *PeerSession) Identity() PeerIdentity { return s.identity.clone() }

// Done is closed once the session has ended; Err is then its cause.
func (s *PeerSession) Done() <-chan struct{} { return s.peer.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *PeerSession) Err() error { return s.peer.session.Err() }

// Next returns the oldest undelivered inbound message with its raw
// segments (Peer is the PeerType). On a public session an MOSDOp, an
// MOSDBackoff or an MCommand also sets ClientOp, Backoff or Command.
// A message that fails its decoder ends the session. Any other message
// has no decoded field set. Once the session ends and its queue drains,
// Next returns ErrPeerExpired with the cause. ctx bounds only this wait.
func (s *PeerSession) Next(ctx context.Context) (ControlMessage, error) {
	return s.peer.next(ctx)
}

// Close ends the session and joins its workers. The peer sees a connection
// reset.
func (s *PeerSession) Close() error { return s.peer.close() }

// PeerListenerOptions configures Daemon.ListenPeers.
type PeerListenerOptions struct {
	// Listener is the consumer's bound socket; the listener owns it.
	Listener  net.Listener
	Messenger MessengerKind
	// Addresses is the address vector this messenger advertises, the
	// public addresses of the consumer's boot. A peer's
	// CLIENT_IDENT target must belong to it.
	Addresses      []ceph.Address
	ConnectionMode messenger.ConnectionMode
	// Authorize admits or refuses each authenticated and identified peer
	// (deny by default). A stock OSD refuses a ticket with empty or
	// unparsable caps (OSD::ms_handle_fast_authentication); the caps
	// grammar is the consumer's, Caps carries them as received.
	Authorize func(context.Context, PeerIdentity) error
	// Bounds and timeouts as on HeartbeatListenerOptions.
	MaxHandshakes     int
	MaxPeers          int
	MaxPendingPeers   int
	HandshakeTimeout  time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
}

// PeerListenerState is a local snapshot.
type PeerListenerState struct {
	Closed     bool
	Err        error
	Messenger  MessengerKind
	Bound      net.Addr
	Advertised []ceph.Address
	Handshakes int
	Peers      int
	Pending    int
	Accepted   uint64
	Refused    uint64
	Failed     uint64
	Recent     []presence.ListenerRefusal
}

// PeerListener accepts public sessions. Its methods are safe
// for concurrent use; the daemon's Close or failure closes it.
type PeerListener struct {
	*osdAcceptor[*PeerSession, PeerIdentity]
	options PeerListenerOptions
}

// ListenPeers starts accepting public sessions (options.Messenger
// MessengerPublic; the cluster messenger is Daemon.Cluster) as this
// OSD on options.Listener, with SERVER_IDENT numeric name <id> and the advertised
// address vector. A peer's authorizer verifies only once WaitRotatingKeys
// has returned a set holding its ticket's secret ID.
func (o *Daemon) ListenPeers(options PeerListenerOptions) (*PeerListener, error) {
	if options.Listener == nil {
		return nil, errors.New("ceph: OSD peer listener requires a bound listener")
	}
	fail := func(err error) (*PeerListener, error) {
		_ = options.Listener.Close()
		return nil, err
	}
	var peers map[uint8]messenger.AcceptPeerFeatures
	switch options.Messenger {
	case MessengerPublic:
		offer := messenger.AcceptPeerFeatures{Supported: policy.OSDPublicFeatures, Required: messenger.RequiredFeatures}
		peers = map[uint8]messenger.AcceptPeerFeatures{uint8(ceph.EntityTypeClient): offer, uint8(ceph.EntityTypeOSD): offer}
	case MessengerCluster:
		return fail(errors.New("ceph: the OSD cluster messenger is lossless; use osd.Daemon.Cluster"))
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
	if err := limits.resolve(d); err != nil {
		return fail(err)
	}
	l := &PeerListener{options: options}
	a := &osdAcceptor[*PeerSession, PeerIdentity]{
		daemon: o, limits: limits, listener: options.Listener, what: options.Messenger.String(),
		public: true,
		policy: messenger.AcceptPolicy{
			Self: uint8(ceph.EntityTypeOSD), ServerID: uint64(o.id), Addresses: options.Addresses,
			Peers: peers, Mode: mode,
			Verifier:       policy.ServiceVerifier(ceph.EntityTypeOSD, o.rotatingKey),
			HandshakeLimit: min(64<<10, limits.MaxFrameSize), MessageLimit: limits.MaxFrameSize,
			GlobalSeq: d.NextGlobalSeq, CheckIdentity: policy.CheckIdentity(policy.ReportOSD),
		},
		identify: l.identity,
		admit:    checkOSDPeerID,
		publish: func(p *osdPeer, id PeerIdentity) *PeerSession {
			return &PeerSession{peer: p, identity: id}
		},
	}
	if options.Authorize != nil {
		a.authorize = func(ctx context.Context, id PeerIdentity) error {
			id.Generation = 0
			return options.Authorize(ctx, id)
		}
	}
	a.init()
	l.osdAcceptor = a
	a.acceptor = daemoncore.Acceptor{Start: a.start, Shutdown: a.shutdown, Close: l.Close}
	if !d.Publish(&a.acceptor) {
		a.cancel()
		return fail(messenger.ErrClosed)
	}
	return l, nil
}

func (l *PeerListener) identity(peer messenger.AcceptedPeer, local, remote netip.AddrPort) PeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	return PeerIdentity{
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
// presence.Listener.Accept's cancellation and terminal semantics.
func (l *PeerListener) Accept(ctx context.Context) (*PeerSession, error) {
	return l.accept(ctx)
}

// WaitRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, blocking under ctx for one. Only the latest 32
// records are kept.
func (l *PeerListener) WaitRefusal(ctx context.Context, after uint64) (presence.ListenerRefusal, error) {
	return l.nextRefusal(ctx, after)
}

// State returns a local snapshot.
func (l *PeerListener) State() PeerListenerState {
	c := l.counts()
	return PeerListenerState{
		Closed: c.Closed, Err: c.Err, Messenger: l.options.Messenger, Bound: c.Bound,
		Advertised: slices.Clone(l.options.Addresses), Handshakes: c.Handshakes, Peers: c.Peers,
		Pending: c.Pending, Accepted: c.Accepted, Refused: c.Refused, Failed: c.Failed, Recent: c.Recent,
	}
}

// Close is idempotent: it closes the listener, every handshake and every
// published session, accepted or not, and joins their workers.
func (l *PeerListener) Close() error { return l.close() }
