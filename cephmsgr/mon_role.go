package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MON daemon role, sessions and authentication (protocol stage 3, SPEC.md
// "Protocol stages"). A MonEndpoint is the messenger side of one monitor
// that the consumer implements; it decides nothing a monitor decides.
//
// Peers and policies (ceph/ceph/blob/v20.2.4/src/ceph_mon.cc,
// ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc; wire contract in
// messenger lossless.go, accept.go and mon_role.go):
//
//   - MON peers, either side connecting (Listen, DialMon): lossless
//     sessions that resume across transport breaks and reset as native
//     ProtocolV2 does, authenticated both ways by a MON-peer authorizer: a
//     ticket for mon. with global ID 0 sealed with the consumer's mon.
//     secret under the all-ones secret ID. An accepting endpoint verifies
//     that ID only against MonSecret and only for service MON.
//   - Clients (Listen): stateless sessions authenticated by the
//     AUTH_MODE_MON CephX exchange, whose KeyServer state (entity secrets,
//     caps, rotating secrets, global IDs) is the consumer's MonKeyServer.
//     Refusals carry the native codes (-EACCES, -EOPNOTSUPP, -EBUSY).
//   - MGR (DialMgr): the mon-mgrc session, authenticated by a ticket for
//     mon. sealed with the MGR rotating secret the consumer supplies.
//   - OSD, MDS and MGR messengers (Listen): stateless service sessions
//     authenticated by AUTH_MODE_MON like clients, each advertised the
//     mask of its type (messenger mon_role.go): the bits a stock
//     daemon requires of a MON and those that select the current form of
//     the maps the MON pushes to it.
//
// Messages (mon_messages.go). Every inbound message is delivered with its
// envelope and, for the MON-to-MON and service types this role decodes,
// the decoded value (MonInboundMessage.Decoded) or the reason it was
// refused (DecodeErr); a refused message does not end the session.
// MonPeer.SendMessage encodes a typed message for the session's negotiated
// features; nothing is sent automatically.
//
// Publication. A peer is published (MonListener.Accept, DialMon) only after
// the session is identified and the consumer's Authorize admitted it. Its
// identity holds the authenticated entity, global ID and caps (AllowAll
// apart from the text), the presented numeric name (a MON's rank, a
// client's CLIENT_IDENT gid), which authentication does not cover,
// addresses, negotiated features, mode and a Generation. A MON peer's
// generation changes with every session established by
// CLIENT_IDENT/SERVER_IDENT, including after a full or partial reset, and
// stays across a resumption; a client's is its SERVER_IDENT global
// sequence. Inbound messages are delivered in order with owned segments and
// their generation; a resumption delivers none twice; undelivered messages
// are bounded and overflow ends the peer with ErrMonPeerOverflow. A frame
// larger than MaxFrameSize is refused before it is read and ends the peer
// with an error wrapping messenger.ErrLimitExceeded (a MON peer's also wraps
// ErrMonPeerOverflow): the lossless session is not resumed, since the peer
// would write the same frame again.
//
// Sends (MonPeer.Send, MonMgrSession.Send) are refused before any write
// (messenger.ErrNotSent) when their frame exceeds MaxFrameSize (also
// messenger.ErrLimitExceeded), and MonPeer sends name the generation they are for and
// are refused the same way for another one. A MON peer's send reports
// acknowledged once the peer's msgr2 ACK covers it (its messenger received
// it, not that its handler ran), not sent when a reset or Close discarded
// it before any write, and uncertain when it was written and then
// discarded. A client session has no acknowledgement tracking: a send is
// not sent or written (uncertain), as the stateless session reports it.
//
// Refusals and failures of accepted connections before publication are
// kept as listener records without key, ticket or proof material; a dial
// returns its own. Cancelling a local wait never cancels a remote action.
// Close is idempotent: it ends every handshake and session, cancels the
// context of every Authorize call in progress, and returns once they have
// returned.

// ErrMonPeerOverflow ends a client peer whose undelivered inbound messages
// exceeded their bounds; a MON peer ends with the same cause, also when it
// sent a frame larger than MaxFrameSize.
var ErrMonPeerOverflow = messenger.ErrLinkOverflow

var errMonPendingFull = errors.New("ceph: pending MON-role peer limit reached")

// ErrMonPeerDenied is the cause recorded for a peer the Authorize hook
// refused, or every peer when no hook is set.
var ErrMonPeerDenied = errors.New("ceph: MON peer not authorized")

// ErrMonAuthBusy, returned by MonKeyServer.StartSession, refuses a client
// with -EBUSY: the auth service is not ready or no global ID is available.
var ErrMonAuthBusy = cephx.ErrMonAuthBusy

// ErrStaleGeneration refuses a send for a session generation that is no
// longer current; it is wrapped with messenger.ErrNotSent.
var ErrStaleGeneration = messenger.ErrStaleGeneration

// MonEntitySecrets is an entity's secret and, during rotation, its pending
// secret (HasPending).
type MonEntitySecrets struct {
	Secret     ceph.Key
	Pending    ceph.Key
	HasPending bool
}

// MonServiceSecret is a service's current rotating secret and the lifetime
// of the tickets it seals.
type MonServiceSecret struct {
	ID     uint64
	Secret ceph.Key
	TTL    time.Duration
}

// MonRotatingSecret is one rotating secret of a service.
type MonRotatingSecret struct {
	ID      uint64
	Secret  ceph.Key
	Expires time.Time
}

// MonKeyServer is the consumer's KeyServer state for AUTH_MODE_MON. Its
// methods run on handshake and session goroutines, possibly concurrently;
// they must not block on them.
type MonKeyServer interface {
	// StartSession keeps a nonzero global ID or assigns one for zero.
	// ErrMonAuthBusy refuses with -EBUSY, any other error with -EACCES.
	StartSession(entity ceph.EntityName, globalID uint64) (uint64, error)
	// Entity returns the entity's secrets; false for an unknown entity.
	Entity(entity ceph.EntityName) (MonEntitySecrets, bool)
	// UsedPendingKey reports that the server fell back to entity's pending
	// secret because the current one did not match (native
	// note_used_pending_key in CephxServiceHandler::handle_request). It is
	// called before the proof made with the pending secret is compared, so
	// the attempt may still be refused: it is not verified proof, and not a
	// completed rotation.
	UsedPendingKey(entity ceph.EntityName)
	// ServiceSecret is the current secret of a service (entity type).
	ServiceSecret(service uint32) (MonServiceSecret, bool)
	// ServiceSecretByID is the secret of a service with exactly id.
	ServiceSecretByID(service uint32, id uint64) (ceph.Key, bool)
	// Caps is the entity's caps for a service; false without an entry.
	Caps(entity ceph.EntityName, service uint32) (allowAll bool, caps string, ok bool)
	// Rotating is the rotating set of the entity's own service type, in
	// ascending ID order, and its max version.
	Rotating(entity ceph.EntityName) ([]MonRotatingSecret, uint64, bool)
}

type monKeys struct{ MonKeyServer }

func publicEntity(n ceph.EntityName) ceph.EntityName { return ceph.EntityName{Type: n.Type, ID: n.ID} }

func (k monKeys) StartSession(n ceph.EntityName, id uint64) (uint64, error) {
	return k.MonKeyServer.StartSession(publicEntity(n), id)
}
func (k monKeys) Entity(n ceph.EntityName) (cephx.MonEntitySecrets, bool) {
	s, ok := k.MonKeyServer.Entity(publicEntity(n))
	out := cephx.MonEntitySecrets{Secret: cephx.FromKey(s.Secret)}
	if s.HasPending {
		out.Pending = cephx.FromKey(s.Pending)
	}
	return out, ok
}
func (k monKeys) UsedPendingKey(n ceph.EntityName) { k.MonKeyServer.UsedPendingKey(publicEntity(n)) }
func (k monKeys) ServiceSecret(service uint32) (cephx.MonServiceSecret, bool) {
	s, ok := k.MonKeyServer.ServiceSecret(service)
	return cephx.MonServiceSecret{ID: s.ID, Secret: cephx.FromKey(s.Secret), TTL: s.TTL}, ok
}
func (k monKeys) ServiceSecretByID(service uint32, id uint64) (cephx.Key, bool) {
	s, ok := k.MonKeyServer.ServiceSecretByID(service, id)
	return cephx.FromKey(s), ok
}
func (k monKeys) Caps(n ceph.EntityName, service uint32) (bool, string, bool) {
	return k.MonKeyServer.Caps(publicEntity(n), service)
}
func (k monKeys) Rotating(n ceph.EntityName) (cephx.RotatingSecrets, bool) {
	secrets, version, ok := k.MonKeyServer.Rotating(publicEntity(n))
	out := cephx.RotatingSecrets{MaxVersion: version}
	for _, s := range secrets {
		out.Keys = append(out.Keys, cephx.RotatingKey{ID: s.ID, Key: cephx.FromKey(s.Secret), Expires: s.Expires})
	}
	return out, ok
}

// MonPeerCaps are a ticket's caps: allow_all apart from the caps text,
// neither interpreted here.
type MonPeerCaps struct {
	AllowAll bool
	Text     string
}

// MonEndpointOptions configures NewMonEndpoint.
type MonEndpointOptions struct {
	// Rank is this monitor's rank: its messenger name MON(rank), sent as
	// the CLIENT_IDENT and SERVER_IDENT numeric name.
	Rank uint64
	// Addresses is this monitor's address vector (its MonMap entry), sent
	// in CLIENT_IDENT and SERVER_IDENT; a peer's target must be one of its
	// entries, and its msgr2 entry (with an endpoint) decides connection
	// races. That the entries reach the listener is the consumer's.
	Addresses      []ManagerAddress
	ConnectionMode messenger.ConnectionMode
	// MonSecret returns the current mon. secret, used to build this
	// monitor's MON-peer authorizers and to verify a peer's.
	MonSecret func() (ceph.Key, bool)
	// MonPeerCaps and MonPeerTicketTTL are what this monitor's own MON
	// service ticket carries (native: the mon. entity's mon caps and
	// auth_service_ticket_ttl, default 1 h).
	MonPeerCaps      MonPeerCaps
	MonPeerTicketTTL time.Duration
	// KeyServer serves AUTH_MODE_MON to clients; Listen requires it.
	KeyServer MonKeyServer
	// InsecureGlobalIDReclaim is native
	// auth_allow_insecure_global_id_reclaim.
	InsecureGlobalIDReclaim bool
	// Authorize admits an authenticated, identified peer before it is
	// published (a new MON-peer session, accepted or dialed, or a client).
	// nil refuses every peer. It runs on the peer's handshake goroutine
	// (DialMon's for a dialed one); its ctx ends with the handshake or
	// Close.
	Authorize func(context.Context, MonPeerIdentity) error
	// Dial opens outgoing connections (default net.Dialer).
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
	// Timeouts and bounds; zero selects the default. MaxBufferedMessages
	// and MaxBufferedBytes bound each peer's and MGR session's undelivered
	// inbound messages, each counting its segments plus 64 bytes. The byte
	// bound refuses a message only behind others: one MaxFrameSize admitted
	// is always queued when nothing is undelivered.
	HandshakeTimeout    time.Duration // 10 s
	MaxHandshakes       int           // 16
	MaxPendingPeers     int           // 16
	MaxBufferedMessages int           // 64
	MaxBufferedBytes    int           // MaxFrameSize
	MaxQueuedMessages   int           // 1024, per MON peer; also the sends in progress per client or MGR session
	MaxFrameSize        uint32        // 16 MiB
	KeepaliveInterval   time.Duration // 15 s
	KeepaliveTimeout    time.Duration // 45 s
}

// MonPeerIdentity is what a published peer's current session established.
// It holds no key or ticket material.
type MonPeerIdentity struct {
	// Generation numbers the session (see the package comment); zero in
	// Authorize.
	Generation uint64
	// EntityType is the peer's (HELLO) entity type.
	EntityType uint32
	// Entity, GlobalID and Caps are from the verified ticket; a dialed MON
	// peer proved the mon. secret by its authorizer reply instead and has
	// Entity "mon." with global ID 0.
	Entity   string
	GlobalID uint64
	Caps     MonPeerCaps
	// PresentedID is the peer's numeric name (a MON's rank from
	// CLIENT_IDENT or SERVER_IDENT, a client's CLIENT_IDENT gid). It is not
	// covered by authentication.
	PresentedID uint64
	// GlobalIDStatus is the AUTH_MODE_MON global-ID state of a client
	// (new_ok, reclaim_ok, ...); empty for a MON peer.
	GlobalIDStatus string
	Addresses      []ManagerAddress
	Features       uint64
	ConnectionMode messenger.ConnectionMode
	// Lossless reports a MON-peer session; Dialed that this side
	// identified the session.
	Lossless, Dialed bool
	Remote           netip.AddrPort
}

// MonInboundMessage is one received message with owned segments and the
// generation of the session it arrived in. MonPeer.Next also decodes it
// (mon_messages.go): Decoded is the value of its type, which may alias the
// segments, or nil with DecodeErr saying why (ErrMonMessageType for a type
// this role does not decode, a version or malformed-content refusal
// otherwise). A refused message does not end the session.
type MonInboundMessage struct {
	Generation                             uint64
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte
	Decoded                                any
	DecodeErr                              error
}

// decoded fills m's Decoded and DecodeErr.
func (p *MonPeer) decoded(m MonInboundMessage) MonInboundMessage {
	v, err := decodeMonMessage(message.Message{Sequence: m.Sequence, Transaction: m.Transaction, Type: m.Type,
		Priority: m.Priority, Version: m.Version, CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle,
		Data: m.Data}, p.endpoint.options.MaxFrameSize)
	if err != nil {
		v = nil
	}
	m.Decoded, m.DecodeErr = v, err
	return m
}

// MonOutboundMessage is one message to send; the library assigns its
// sequence.
type MonOutboundMessage struct {
	Transaction                            uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte
}

// MonSendState is a send's outcome so far.
type MonSendState uint8

const (
	MonSendQueued       = MonSendState(messenger.SendQueued)
	MonSendWritten      = MonSendState(messenger.SendWritten)
	MonSendAcknowledged = MonSendState(messenger.SendAcknowledged)
	MonSendNotSent      = MonSendState(messenger.SendNotSent)
	MonSendUncertain    = MonSendState(messenger.SendUncertain)
)

// MonSend is one send's handle.
type MonSend struct {
	outbound *messenger.Outbound
	state    MonSendState
	err      error
}

// State returns the outcome so far and, once final and not acknowledged,
// its cause.
func (s *MonSend) State() (MonSendState, error) {
	if s.outbound == nil {
		return s.state, s.err
	}
	state, err := s.outbound.State()
	return MonSendState(state), err
}

// Result returns nil once acknowledged, an error wrapping messenger.ErrNotSent when
// discarded before any write, or an *messenger.OutcomeUnknownError when written and
// not acknowledged in the end (a client send's only written outcome). ctx
// bounds only this wait.
func (s *MonSend) Result(ctx context.Context) error {
	if s.outbound == nil {
		return s.err
	}
	return s.outbound.Result(ctx)
}

// MonEndpoint is one MON-role messenger. Its methods are safe for
// concurrent use.
type MonEndpoint struct {
	options  MonEndpointOptions
	mode     messenger.ConnectionMode
	lossless *messenger.Lossless

	// ctx ends with Close; setups counts DialMgr calls in progress.
	ctx    context.Context
	cancel context.CancelFunc
	setups sync.WaitGroup

	mu        sync.Mutex
	closed    bool
	peers     map[*messenger.Link]*MonPeer
	listeners map[*MonListener]struct{}
	mgrs      map[*MonMgrSession]struct{}
}

// NewMonEndpoint validates options and starts no I/O.
func NewMonEndpoint(options MonEndpointOptions) (*MonEndpoint, error) {
	mode := connect.Mode(options.ConnectionMode)
	if mode == 0 {
		return nil, errors.New("ceph: invalid connection mode")
	}
	if options.MonSecret == nil {
		return nil, errors.New("ceph: MON endpoint requires a mon. secret")
	}
	if len(options.Addresses) == 0 || len(options.Addresses) > 16 {
		return nil, errors.New("ceph: MON endpoint needs 1 to 16 addresses")
	}
	hasMsgr2 := false
	for _, a := range options.Addresses {
		hasMsgr2 = hasMsgr2 || (a.Type == 2 && a.Endpoint.IsValid())
	}
	if !hasMsgr2 {
		return nil, errors.New("ceph: MON endpoint needs a msgr2 address with an endpoint")
	}
	options.Addresses = slices.Clone(options.Addresses)
	if options.MonPeerTicketTTL == 0 {
		options.MonPeerTicketTTL = time.Hour
	}
	if options.HandshakeTimeout == 0 {
		options.HandshakeTimeout = 10 * time.Second
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = 16 << 20
	}
	if options.MaxBufferedBytes == 0 {
		options.MaxBufferedBytes = int(options.MaxFrameSize)
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = 15 * time.Second
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = 45 * time.Second
	}
	for _, f := range []struct {
		v        *int
		def, max int
	}{{&options.MaxHandshakes, 16, 1024}, {&options.MaxPendingPeers, 16, 65536}, {&options.MaxBufferedMessages, 64, 4096}, {&options.MaxQueuedMessages, 1024, 65536}} {
		if *f.v == 0 {
			*f.v = f.def
		}
		if *f.v < 1 || *f.v > f.max {
			return nil, errors.New("ceph: MON endpoint bound out of range")
		}
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 || options.MaxBufferedBytes < 1024 || options.HandshakeTimeout < 0 || options.MonPeerTicketTTL < 0 ||
		options.KeepaliveInterval < 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return nil, errors.New("ceph: invalid MON endpoint bounds")
	}
	if options.Dial == nil {
		var d net.Dialer
		options.Dial = d.DialContext
	}
	e := &MonEndpoint{options: options, mode: mode, peers: make(map[*messenger.Link]*MonPeer), listeners: make(map[*MonListener]struct{}), mgrs: make(map[*MonMgrSession]struct{})}
	lossless, err := messenger.NewLossless(messenger.LosslessConfig{
		Self: uint8(ceph.EntityTypeMon), PeerType: uint8(ceph.EntityTypeMon), Name: options.Rank,
		Addresses: wireAddresses(options.Addresses), Supported: policy.MonPeerFeatures, Required: policy.MonPeerRequiredFeatures,
		Mode: mode, HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		Authenticator: e.monPeerAuth, Dial: e.dialAddress, HandshakeTimeout: options.HandshakeTimeout,
		KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
		MaxQueued: options.MaxQueuedMessages, MaxInboundMessages: options.MaxBufferedMessages, MaxInboundBytes: options.MaxBufferedBytes,
	})
	if err != nil {
		return nil, err
	}
	e.lossless = lossless
	e.ctx, e.cancel = context.WithCancel(context.Background())
	return e, nil
}

func (e *MonEndpoint) monPeerAuth() (messenger.Authenticator, error) {
	secret, ok := e.options.MonSecret()
	if !ok {
		return nil, errors.New("ceph: no mon. secret")
	}
	a, err := cephx.NewMonPeerAuthorizer(cephx.FromKey(secret), cephx.AuthorizerTicket{AllowAll: e.options.MonPeerCaps.AllowAll, Caps: e.options.MonPeerCaps.Text, TTL: e.options.MonPeerTicketTTL})
	if err != nil {
		return nil, err
	}
	return policy.MonRoleAuth{Authorizer: a, Rank: e.options.Rank}, nil
}

func (e *MonEndpoint) dialAddress(ctx context.Context, a ceph.Address) (net.Conn, error) {
	return e.options.Dial(ctx, "tcp", a.Endpoint.String())
}

func (e *MonEndpoint) monSecret() (cephx.Key, bool) {
	k, ok := e.options.MonSecret()
	return cephx.FromKey(k), ok
}

// peerFor returns the published MonPeer of a link, creating it.
func (e *MonEndpoint) peerFor(l *messenger.Link) (*MonPeer, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		l.Close()
		return nil, messenger.ErrClosed
	}
	p := e.peers[l]
	if p == nil {
		p = &MonPeer{endpoint: e, link: l}
		e.peers[l] = p
	}
	return p, nil
}

// DialMon returns the MON-peer session with the monitor at addresses (its
// MonMap address vector), establishing it first when none exists; an
// existing one, dialed or accepted, is returned as it is (one another
// DialMon is establishing once that call has admitted it). A session this
// call establishes is published only after Authorize admitted its
// identity (Generation 0, Dialed set; the presented rank is not
// authenticated); a refusal, or no Authorize, closes it and is returned
// wrapping ErrMonPeerDenied.
func (e *MonEndpoint) DialMon(ctx context.Context, addresses []ManagerAddress) (*MonPeer, error) {
	l, err := e.lossless.Dial(ctx, wireAddresses(addresses), func(ctx context.Context, id messenger.LinkIdentity) error {
		if e.options.Authorize == nil {
			return ErrMonPeerDenied
		}
		identity := linkIdentity(id, connect.Mode(e.options.ConnectionMode))
		identity.Generation = 0
		if err := e.options.Authorize(ctx, identity); err != nil {
			return fmt.Errorf("%w: %w", ErrMonPeerDenied, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.peerFor(l)
}

// Close is idempotent: it closes every listener, session (MON peer,
// client, mon-mgrc) and dial of the endpoint, refuses new ones with
// messenger.ErrClosed, and returns once their workers (and the Authorize calls it
// canceled) have returned.
func (e *MonEndpoint) Close() error {
	e.mu.Lock()
	e.closed = true
	listeners := make([]*MonListener, 0, len(e.listeners))
	for l := range e.listeners {
		listeners = append(listeners, l)
	}
	e.mu.Unlock()
	e.cancel()
	for _, l := range listeners {
		l.Close()
	}
	e.lossless.Close()
	e.setups.Wait()
	e.mu.Lock()
	mgrs := make([]*MonMgrSession, 0, len(e.mgrs))
	for s := range e.mgrs {
		mgrs = append(mgrs, s)
	}
	e.mu.Unlock()
	for _, s := range mgrs {
		s.Close()
	}
	return nil
}

// MonPeer is one published session: a MON peer's lossless session, which
// outlives its transports, or a client's stateless one.
type MonPeer struct {
	endpoint *MonEndpoint
	link     *messenger.Link

	// Stateless sessions only.
	session  *messenger.Session
	identity MonPeerIdentity
	auth     *cephx.MonAuthServer
	authMu   sync.Mutex
	sends    chan struct{} // admitStatelessSend slots
	mu       sync.Mutex
	changed  chan struct{}
	queue    []MonInboundMessage
	sizes    []int
	bytes    int
	err      error
}

// Identity returns the current session's identity; slices are copies.
func (p *MonPeer) Identity() MonPeerIdentity {
	if p.link == nil {
		id := p.identity
		id.Addresses = slices.Clone(id.Addresses)
		return id
	}
	return linkIdentity(p.link.Identity(), connect.Mode(p.endpoint.options.ConnectionMode))
}

func linkIdentity(id messenger.LinkIdentity, mode messenger.ConnectionMode) MonPeerIdentity {
	out := MonPeerIdentity{
		Generation: id.Generation, EntityType: ceph.EntityTypeMon, Entity: ceph.EntityName{Type: ceph.EntityTypeMon, ID: ""}.String(),
		PresentedID: id.PeerID, Addresses: managerAddresses(id.Addresses), Features: id.Features,
		ConnectionMode: mode, Lossless: true, Dialed: id.Dialed,
	}
	if !id.Dialed {
		out.Caps = MonPeerCaps{AllowAll: policy.PeerTicket(id.Auth).AllowAll, Text: policy.PeerTicket(id.Auth).Caps}
	}
	return out
}

// Next returns the oldest undelivered inbound message; accepted messages
// drain before the terminal cause. ctx bounds only this wait.
func (p *MonPeer) Next(ctx context.Context) (MonInboundMessage, error) {
	if p.link != nil {
		m, err := p.link.Next(ctx)
		if err != nil {
			return MonInboundMessage{}, err
		}
		d := m.Message
		return p.decoded(MonInboundMessage{Generation: m.Generation, Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type,
			Priority: d.Priority, Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data}), nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return MonInboundMessage{}, err
		}
		done := ctx.Done()
		p.mu.Lock()
		if signaled(done) {
			p.mu.Unlock()
			return MonInboundMessage{}, ctx.Err()
		}
		if len(p.queue) > 0 {
			m := p.queue[0]
			p.queue[0] = MonInboundMessage{}
			p.queue = p.queue[1:]
			p.bytes -= p.sizes[0]
			p.sizes = p.sizes[1:]
			p.mu.Unlock()
			return p.decoded(m), nil
		}
		err, changed := p.err, p.changed
		p.mu.Unlock()
		if err != nil {
			return MonInboundMessage{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MonInboundMessage{}, ctx.Err()
		}
	}
}

// Send queues m for the session of generation (see the package comment).
// ctx bounds only the decision to queue (a MON peer) or the write's start
// (a client).
func (p *MonPeer) Send(ctx context.Context, generation uint64, m MonOutboundMessage) (*MonSend, error) {
	data := message.Message{Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version,
		CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle, Data: m.Data}
	if p.link != nil {
		o, err := p.link.Send(ctx, generation, data)
		if err != nil {
			return nil, err
		}
		return &MonSend{outbound: o}, nil
	}
	if generation != p.identity.Generation {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, ErrStaleGeneration)
	}
	if err := monFrameFits(data, p.endpoint.options.MaxFrameSize); err != nil {
		return nil, err
	}
	release, err := admitStatelessSend(ctx, p.sends, p.session)
	if err != nil {
		return nil, err
	}
	defer release()
	data.Front, data.Middle, data.Data = slices.Clone(m.Front), slices.Clone(m.Middle), slices.Clone(m.Data)
	err = p.session.Deliver(ctx, data)
	switch {
	case err == nil:
		return &MonSend{state: MonSendUncertain, err: &messenger.OutcomeUnknownError{Cause: errors.New("ceph: written to a client session without acknowledgement tracking")}}, nil
	case errors.Is(err, messenger.ErrNotSent):
		return nil, err
	}
	return &MonSend{state: MonSendUncertain, err: err}, nil
}

// CephX answers one in-session CephX request of a client (the auth_payload
// of its CEPH_MSG_AUTH) with the result bytes and status native puts in
// MAuthReply, under the session's AUTH_MODE_MON state. A MON peer has none
// (status -EACCES).
func (p *MonPeer) CephX(request []byte) ([]byte, int32) {
	if p.auth == nil {
		return nil, cephx.CodeEACCES
	}
	p.authMu.Lock()
	defer p.authMu.Unlock()
	return p.auth.Handle(request)
}

// Break closes a MON peer's current transport as a transport fault would;
// the session continues (standby or reconnect) as native does. A client
// session ends.
func (p *MonPeer) Break() {
	if p.link != nil {
		p.link.Break()
		return
	}
	p.session.Fail(errors.New("ceph: transport broken locally"))
}

// Done is closed when the session ended; Err is then its cause.
func (p *MonPeer) Done() <-chan struct{} {
	if p.link != nil {
		return p.link.Done()
	}
	return p.session.Done()
}

// Err is the terminal cause, nil while open.
func (p *MonPeer) Err() error {
	if p.link != nil {
		return p.link.Err()
	}
	return p.session.Err()
}

// State reports a MON peer's session counters (zero for a client).
func (p *MonPeer) State() (resumes, resets uint64) {
	if p.link == nil {
		return 0, 0
	}
	s := p.link.State()
	return s.Resumes, s.Resets
}

// Close is idempotent and ends the session; a MON peer's queued messages
// finish as not sent and written ones as uncertain.
func (p *MonPeer) Close() error {
	if p.link != nil {
		p.link.Close()
		p.endpoint.mu.Lock()
		delete(p.endpoint.peers, p.link)
		p.endpoint.mu.Unlock()
		return nil
	}
	p.session.Fail(messenger.ErrClosed)
	p.session.Wait()
	return nil
}

func (p *MonPeer) enqueue(m message.Message) error {
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	options := p.endpoint.options
	if len(p.queue) >= options.MaxBufferedMessages || len(p.queue) > 0 && p.bytes+size > options.MaxBufferedBytes {
		return fmt.Errorf("%w: %w", ErrMonPeerOverflow, wire.ErrLimit)
	}
	p.queue = append(p.queue, MonInboundMessage{
		Generation: p.identity.Generation, Sequence: m.Sequence, Transaction: m.Transaction, Type: m.Type, Priority: m.Priority,
		Version: m.Version, CompatVersion: m.CompatVersion,
		Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data),
	})
	p.sizes = append(p.sizes, size)
	p.bytes += size
	close(p.changed)
	p.changed = make(chan struct{})
	return nil
}

func (p *MonPeer) closed(err error) {
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
}

// MonListenerRefusal is one connection that did not become a published
// session: refused deliberately or failed. It carries no key material.
type MonListenerRefusal struct {
	Sequence uint64
	Time     time.Time
	Remote   netip.AddrPort
	Stage    string
	Refused  bool
	Reason   string
	Entity   string
	Err      error
}

// MonListenerState is a local view without I/O.
type MonListenerState struct {
	Closed     bool
	Err        error
	Bound      net.Addr
	Handshakes int
	Pending    int
	Accepted   uint64 // Published sessions (new MON-peer sessions and clients).
	Continued  uint64 // Connections that continued an existing MON-peer session.
	Refused    uint64
	Failed     uint64
	Recent     []MonListenerRefusal
}

// MonListener accepts connections for a MonEndpoint. Its methods are safe
// for concurrent use.
type MonListener struct {
	endpoint *MonEndpoint
	listener net.Listener
	policy   messenger.AcceptPolicy
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu         sync.Mutex
	changed    chan struct{}
	closed     bool
	failure    error
	handshakes int
	// reserved counts handshakes holding a pending slot from admission to
	// publication, so len(pending)+reserved never exceeds MaxPendingPeers.
	reserved  int
	pending   []*MonPeer
	clients   map[*MonPeer]struct{}
	accepted  uint64
	continued uint64
	refused   uint64
	failed    uint64
	recent    []MonListenerRefusal
}

// Listen starts accepting on listener, which the consumer bound and Listen
// owns from then on.
func (e *MonEndpoint) Listen(listener net.Listener) (*MonListener, error) {
	if listener == nil {
		return nil, errors.New("ceph: MON listener requires a bound listener")
	}
	if e.options.KeyServer == nil {
		listener.Close()
		return nil, errors.New("ceph: MON listener requires a key server")
	}
	o := e.options
	ctx, cancel := context.WithCancel(context.Background())
	l := &MonListener{endpoint: e, listener: listener, ctx: ctx, cancel: cancel, changed: make(chan struct{}), clients: make(map[*MonPeer]struct{})}
	l.policy = messenger.AcceptPolicy{
		Self: uint8(ceph.EntityTypeMon), ServerID: o.Rank, Addresses: wireAddresses(o.Addresses),
		Peers: map[uint8]messenger.AcceptPeerFeatures{
			uint8(ceph.EntityTypeMon):    {Supported: policy.MonPeerFeatures, Required: policy.MonPeerRequiredFeatures},
			uint8(ceph.EntityTypeClient): {Supported: policy.MonClientPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
			uint8(ceph.EntityTypeOSD):    {Supported: policy.MonOSDPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
			uint8(ceph.EntityTypeMDS):    {Supported: policy.MonMDSPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
			uint8(ceph.EntityTypeMgr):    {Supported: policy.MonMgrPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
		},
		Mode: e.mode, Verifier: policy.MonVerifier(e.monSecret, monKeys{o.KeyServer}, o.InsecureGlobalIDReclaim),
		HandshakeLimit: min(64<<10, o.MaxFrameSize), MessageLimit: o.MaxFrameSize,
		GlobalSeq: e.lossless.NextGlobalSeq, CheckIdentity: monCheckIdentity, Lossless: e.lossless,
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cancel()
		listener.Close()
		return nil, messenger.ErrClosed
	}
	e.listeners[l] = struct{}{}
	l.wg.Add(1)
	e.mu.Unlock()
	go l.serve()
	return l, nil
}

// monCheckIdentity binds a MON peer's ticket to its HELLO type: mon. with
// global ID 0. Like the stock MON (Monitor::ms_handle_fast_authentication),
// it does not bind any other HELLO type to the ticket's entity: a daemon's
// startup MonClient (MonClient::get_monmap_and_config) connects through a
// CLIENT messenger with its own osd., mds. or mgr. ticket, and the session
// is a client session under that name; an OSD, MDS or MGR messenger is a
// service session of that type under the ticket's name. The presented
// numeric name is reported, not bound.
func monCheckIdentity(p messenger.AcceptedPeer) error {
	t := policy.PeerTicket(p.Auth)
	if p.PeerType == uint8(ceph.EntityTypeMon) && (t.EntityType != ceph.EntityTypeMon || t.EntityID != "" || t.GlobalID != 0) {
		return fmt.Errorf("%w: a MON peer's ticket must be mon. with global ID 0", messenger.ErrPeerIdentity)
	}
	return nil
}

func (l *MonListener) signal() { close(l.changed); l.changed = make(chan struct{}) } // mu held

func (l *MonListener) record(r MonListenerRefusal) { // mu held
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

func (l *MonListener) serve() {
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
		if l.handshakes >= l.endpoint.options.MaxHandshakes {
			l.record(MonListenerRefusal{Time: time.Now(), Remote: remoteOf(conn), Stage: "admission", Refused: true, Reason: "too many concurrent handshakes"})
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

func (l *MonListener) identity(peer messenger.AcceptedPeer, remote netip.AddrPort) MonPeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	id := MonPeerIdentity{
		Generation: peer.ServerGlobalSeq, EntityType: uint32(peer.PeerType), Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(),
		GlobalID: t.GlobalID, Caps: MonPeerCaps{AllowAll: t.AllowAll, Text: t.Caps}, PresentedID: peer.PeerID,
		Addresses: managerAddresses(peer.Addresses), Features: peer.Features, ConnectionMode: connect.Mode(l.endpoint.options.ConnectionMode),
		Lossless: peer.PeerType == uint8(ceph.EntityTypeMon), Remote: remote,
	}
	if policy.MonAuthServer(peer) != nil {
		id.GlobalIDStatus = policy.MonAuthServer(peer).GlobalIDStatus().String()
	}
	return id
}

func (l *MonListener) handshake(conn net.Conn) {
	defer l.wg.Done()
	remote := remoteOf(conn)
	accept := l.policy
	// A peer that may publish a new session reserves a pending slot until
	// it is published or fails. A MON peer with a live session continues
	// it without one (it publishes nothing); should that session close
	// before the claim, publication rechecks the bound.
	reserved := false
	accept.Authorize = func(ctx context.Context, peer messenger.AcceptedPeer) error {
		if peer.PeerType != uint8(ceph.EntityTypeMon) || !l.endpoint.lossless.Live(peer.Addresses) {
			l.mu.Lock()
			if len(l.pending)+l.reserved < l.endpoint.options.MaxPendingPeers {
				l.reserved++
				reserved = true
			}
			l.mu.Unlock()
			if !reserved {
				return errMonPendingFull
			}
		}
		if l.endpoint.options.Authorize == nil {
			return ErrMonPeerDenied
		}
		id := l.identity(peer, remote)
		id.Generation = 0
		if err := l.endpoint.options.Authorize(ctx, id); err != nil {
			return fmt.Errorf("%w: %w", ErrMonPeerDenied, err)
		}
		return nil
	}
	transport, peer, err := messenger.Accept(l.ctx, conn, accept, l.endpoint.options.HandshakeTimeout)
	var published *MonPeer
	if err == nil && peer.Link != nil {
		if !peer.Published {
			l.mu.Lock()
			if reserved {
				l.reserved--
			}
			l.handshakes--
			l.continued++
			l.signal()
			l.mu.Unlock()
			return
		}
		published, err = l.endpoint.peerFor(peer.Link)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.handshakes--
	if reserved {
		l.reserved--
	}
	if err == nil && (l.closed || (!reserved && len(l.pending)+l.reserved >= l.endpoint.options.MaxPendingPeers)) {
		if transport != nil {
			transport.Conn.Close()
		}
		if published != nil {
			published.link.Close()
		}
		cause := messenger.ErrClosed
		if !l.closed {
			cause = errMonPendingFull
		}
		err = &messenger.AcceptError{Stage: "admission", Err: cause}
	}
	if err != nil {
		refusal := MonListenerRefusal{Time: time.Now(), Remote: remote, Reason: err.Error(), Err: err}
		var accept *messenger.AcceptError
		if errors.As(err, &accept) {
			refusal.Stage, refusal.Refused, refusal.Reason = string(accept.Stage), accept.Refused, accept.Err.Error()
		}
		if policy.PeerTicket(peer.Auth).EntityType != 0 {
			refusal.Entity = ceph.EntityName{Type: policy.PeerTicket(peer.Auth).EntityType, ID: policy.PeerTicket(peer.Auth).EntityID}.String()
		}
		l.record(refusal)
		return
	}
	if published == nil {
		p := &MonPeer{endpoint: l.endpoint, identity: l.identity(peer, remote), auth: policy.MonAuthServer(peer), sends: make(chan struct{}, l.endpoint.options.MaxQueuedMessages), changed: make(chan struct{})}
		o := l.endpoint.options
		config := messenger.Config{WriteTimeout: o.HandshakeTimeout, KeepaliveInterval: o.KeepaliveInterval, KeepaliveTimeout: o.KeepaliveTimeout, Inbound: true}
		p.session = messenger.New(transport, config, p.enqueue, p.closed)
		l.clients[p] = struct{}{}
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			<-p.session.Done()
			p.session.Wait()
			l.mu.Lock()
			delete(l.clients, p)
			l.mu.Unlock()
		}()
		p.session.Start()
		published = p
	}
	l.pending = append(l.pending, published)
	l.accepted++
	l.signal()
}

// Accept returns the next published peer: a new MON-peer session or a
// client. ctx bounds only this wait; a canceled wait consumes nothing.
func (l *MonListener) Accept(ctx context.Context) (*MonPeer, error) {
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
			p := l.pending[0]
			l.pending = l.pending[1:]
			l.signal()
			l.mu.Unlock()
			return p, nil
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

func (l *MonListener) terminalLocked() error {
	if l.failure != nil {
		return l.failure
	}
	if l.closed {
		return messenger.ErrClosed
	}
	return nil
}

// WaitRefusal returns the oldest kept record whose Sequence exceeds after,
// waiting under ctx. Only the latest 32 records are kept.
func (l *MonListener) WaitRefusal(ctx context.Context, after uint64) (MonListenerRefusal, error) {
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
			return MonListenerRefusal{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MonListenerRefusal{}, ctx.Err()
		}
	}
}

// State returns a local snapshot.
func (l *MonListener) State() MonListenerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return MonListenerState{
		Closed: l.closed, Err: l.failure, Bound: l.listener.Addr(), Handshakes: l.handshakes, Pending: len(l.pending),
		Accepted: l.accepted, Continued: l.continued, Refused: l.refused, Failed: l.failed, Recent: slices.Clone(l.recent),
	}
}

// Close is idempotent: it closes the listener, its handshakes and its
// client sessions, and returns once their workers have. MON-peer sessions
// belong to the endpoint and stay.
func (l *MonListener) Close() error {
	l.mu.Lock()
	l.closed = true
	clients := make([]*MonPeer, 0, len(l.clients))
	for p := range l.clients {
		clients = append(clients, p)
	}
	l.signal()
	l.mu.Unlock()
	l.cancel()
	l.listener.Close()
	for _, p := range clients {
		p.session.Fail(messenger.ErrClosed)
	}
	l.wg.Wait()
	l.endpoint.mu.Lock()
	delete(l.endpoint.listeners, l)
	l.endpoint.mu.Unlock()
	return nil
}

// MonMgrDial is one mon-mgrc connection to a MGR.
type MonMgrDial struct {
	// Address is the MGR's msgr2 address (MgrMap); MgrGID, when nonzero,
	// must be its SERVER_IDENT numeric name.
	Address ManagerAddress
	MgrGID  uint64
	// SecretID and Secret are the MGR rotating secret the ticket is sealed
	// with (native: the KeyServer's current MGR secret); Caps and TTL what
	// the ticket carries.
	SecretID uint64
	Secret   ceph.Key
	Caps     MonPeerCaps
	TTL      time.Duration
}

// MonMgrSession is the lossy mon-mgrc session to a MGR. Its undelivered
// inbound messages are bounded by MaxBufferedMessages and
// MaxBufferedBytes, as a client's are; overflow ends it with
// ErrMonPeerOverflow.
type MonMgrSession struct {
	endpoint *MonEndpoint
	session  *messenger.Session
	features uint64
	maxFrame uint32
	sends    chan struct{} // admitStatelessSend slots
	mu       sync.Mutex
	changed  chan struct{}
	queue    []MonInboundMessage
	sizes    []int
	bytes    int
	err      error
}

// DialMgr connects the mon-mgrc messenger to a MGR (see MonMgrDial). ctx
// and Close both end the dial; the session it returns ends with Close.
func (e *MonEndpoint) DialMgr(ctx context.Context, dial MonMgrDial) (*MonMgrSession, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, messenger.ErrClosed
	}
	e.setups.Add(1)
	e.mu.Unlock()
	defer e.setups.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(e.ctx, cancel)()
	s, err := e.dialMgr(ctx, dial)
	if err != nil && e.ctx.Err() != nil && !errors.Is(err, messenger.ErrClosed) {
		err = fmt.Errorf("%w: %w", messenger.ErrClosed, err)
	}
	return s, err
}

func (e *MonEndpoint) dialMgr(ctx context.Context, dial MonMgrDial) (*MonMgrSession, error) {
	if dial.TTL == 0 {
		dial.TTL = time.Hour
	}
	a, err := cephx.NewMonMgrAuthorizer(dial.SecretID, cephx.FromKey(dial.Secret), cephx.AuthorizerTicket{AllowAll: dial.Caps.AllowAll, Caps: dial.Caps.Text, TTL: dial.TTL})
	if err != nil {
		return nil, err
	}
	instance, err := messenger.NewInstance()
	if err != nil {
		return nil, err
	}
	target := wireAddresses([]ManagerAddress{dial.Address})[0]
	conn, err := e.options.Dial(ctx, "tcp", target.Endpoint.String())
	if err != nil {
		return nil, err
	}
	t, err := policy.HandshakeMonMgrc(ctx, conn, target, dial.MgrGID, policy.MonRoleAuth{Authorizer: a, Rank: e.options.Rank}, e.mode, e.options.MaxFrameSize, e.options.HandshakeTimeout, instance)
	if err != nil {
		return nil, err
	}
	s := &MonMgrSession{endpoint: e, features: t.Features, maxFrame: e.options.MaxFrameSize, sends: make(chan struct{}, e.options.MaxQueuedMessages), changed: make(chan struct{})}
	s.session = messenger.New(t, messenger.Config{WriteTimeout: e.options.HandshakeTimeout, KeepaliveInterval: e.options.KeepaliveInterval, KeepaliveTimeout: e.options.KeepaliveTimeout, Inbound: true}, s.enqueue, s.closed)
	e.mu.Lock()
	closed := e.closed
	if !closed {
		e.mgrs[s] = struct{}{}
	}
	e.mu.Unlock()
	if closed {
		s.session.Fail(messenger.ErrClosed)
		return nil, messenger.ErrClosed
	}
	// A Close between registration and Start has failed the session, and
	// Start then starts nothing.
	s.session.Start()
	return s, nil
}

func (s *MonMgrSession) enqueue(m message.Message) error {
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	s.mu.Lock()
	defer s.mu.Unlock()
	options := s.endpoint.options
	if len(s.queue) >= options.MaxBufferedMessages || len(s.queue) > 0 && s.bytes+size > options.MaxBufferedBytes {
		return fmt.Errorf("%w: %w", ErrMonPeerOverflow, wire.ErrLimit)
	}
	s.queue = append(s.queue, MonInboundMessage{Sequence: m.Sequence, Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version,
		CompatVersion: m.CompatVersion, Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data)})
	s.sizes = append(s.sizes, size)
	s.bytes += size
	close(s.changed)
	s.changed = make(chan struct{})
	return nil
}

func (s *MonMgrSession) closed(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
	s.endpoint.mu.Lock()
	delete(s.endpoint.mgrs, s)
	s.endpoint.mu.Unlock()
}

// Features is the negotiated feature set.
func (s *MonMgrSession) Features() uint64 { return s.features }

// Next returns the oldest undelivered message from the MGR. A canceled
// ctx consumes nothing.
func (s *MonMgrSession) Next(ctx context.Context) (MonInboundMessage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return MonInboundMessage{}, err
		}
		done := ctx.Done()
		s.mu.Lock()
		if signaled(done) {
			s.mu.Unlock()
			return MonInboundMessage{}, ctx.Err()
		}
		if len(s.queue) > 0 {
			m := s.queue[0]
			s.queue = s.queue[1:]
			s.bytes -= s.sizes[0]
			s.sizes = s.sizes[1:]
			s.mu.Unlock()
			return m, nil
		}
		err, changed := s.err, s.changed
		s.mu.Unlock()
		if err != nil {
			return MonInboundMessage{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MonInboundMessage{}, ctx.Err()
		}
	}
}

// Send writes m: nil once written (the session is lossy, so delivery stays
// unconfirmed), an error wrapping messenger.ErrNotSent when never started, or an
// *messenger.OutcomeUnknownError.
func (s *MonMgrSession) Send(ctx context.Context, m MonOutboundMessage) error {
	data := message.Message{Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version,
		CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle, Data: m.Data}
	if err := monFrameFits(data, s.maxFrame); err != nil {
		return err
	}
	release, err := admitStatelessSend(ctx, s.sends, s.session)
	if err != nil {
		return err
	}
	defer release()
	data.Front, data.Middle, data.Data = slices.Clone(m.Front), slices.Clone(m.Middle), slices.Clone(m.Data)
	return s.session.Deliver(ctx, data)
}

// admitStatelessSend takes one of a stateless session's send slots
// (MaxQueuedMessages) before the message is copied, so a refused Send
// copies nothing and the copies held by Sends in progress stay bounded.
// Taking a slot ends with ctx or the session; release returns it once
// Deliver has returned.
func admitStatelessSend(ctx context.Context, slots chan struct{}, s *messenger.Session) (release func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, notSent(err)
	}
	if err := s.Err(); err != nil {
		return nil, notSent(err)
	}
	select {
	case slots <- struct{}{}:
		return func() { <-slots }, nil
	case <-ctx.Done():
		return nil, notSent(ctx.Err())
	case <-s.Done():
		return nil, notSent(s.Err())
	}
}

// monFrameFits refuses, before a stateless session would start the write
// and fail it locally (failing the session), a message whose frame exceeds
// limit.
func monFrameFits(m message.Message, limit uint32) error {
	if m.FrameSize() > uint64(limit) {
		return fmt.Errorf("%w: message frame exceeds MaxFrameSize: %w", messenger.ErrNotSent, messenger.ErrLimitExceeded)
	}
	return nil
}

// Done is closed when the session ended; Err is then its cause.
func (s *MonMgrSession) Done() <-chan struct{} { return s.session.Done() }
func (s *MonMgrSession) Err() error            { return s.session.Err() }

// Close is idempotent.
func (s *MonMgrSession) Close() error {
	s.session.Fail(messenger.ErrClosed)
	s.session.Wait()
	return nil
}
