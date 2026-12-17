package mon

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// An Endpoint is the messenger side of one monitor
// that the consumer implements; it decides nothing a monitor decides.
//
// Peers and policies (ceph/ceph/blob/v20.2.4/src/ceph_mon.cc,
// ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc; wire contract in
// messenger.Lossless, messenger.Accept and Endpoint):
//
//   - MON peers, either side connecting (Listen, DialMon): lossless
//     sessions that resume across transport breaks and reset as native
//     ProtocolV2 does, authenticated both ways by a MON-peer authorizer: a
//     ticket for mon. with global ID 0 sealed with the consumer's mon.
//     secret under the all-ones secret ID. An accepting endpoint verifies
//     that ID only against MonSecret and only for service MON.
//   - Clients (Listen): stateless sessions authenticated by the
//     AUTH_MODE_MON CephX exchange, whose KeyServer state (entity secrets,
//     caps, rotating secrets, global IDs) is the consumer's KeyServer.
//     Refusals carry the native codes (-EACCES, -EOPNOTSUPP, -EBUSY).
//   - MGR (DialManager): the mon-mgrc session, authenticated by a ticket for
//     mon. sealed with the MGR rotating secret the consumer supplies.
//   - OSD, MDS and MGR messengers (Listen): stateless service sessions
//     authenticated by AUTH_MODE_MON like clients, each advertised the
//     mask of its type (internal/policy): the bits a stock
//     daemon requires of a MON and those that select the current form of
//     the maps the MON pushes to it.
//
// Every inbound message is delivered with its
// envelope and, for the MON-to-MON and service types this role decodes,
// the decoded value (InboundMessage.Decoded) or the reason it was
// refused (DecodeErr); a refused message does not end the session.
// Peer.SendMessage encodes a typed message for the session's negotiated
// features; nothing is sent automatically.
//
// A peer is published (Listener.Accept, DialMon) only after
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
// are bounded and overflow ends the peer with messenger.ErrLinkOverflow. A frame
// larger than MaxFrameSize is refused before it is read and ends the peer
// with an error wrapping messenger.ErrLimitExceeded (a MON peer's also wraps
// messenger.ErrLinkOverflow): the lossless session is not resumed, since the peer
// would write the same frame again.
//
// Sends (Peer.Send, MgrSession.Send) are refused before any write
// (messenger.ErrNotSent) when their frame exceeds MaxFrameSize (also
// messenger.ErrLimitExceeded), and Peer sends name the generation they are for and
// are refused the same way for another one. A MON peer's send reports
// acknowledged once the peer's msgr2 ACK covers it (its messenger received
// it, not that its handler ran), not sent when a reset or Close discarded
// it before any write, and uncertain when it was written and then
// discarded. A client session has no acknowledgement tracking: a send is
// either refused before writing or uncertain once the write starts.
//
// Refusals and failures of accepted connections before publication are
// kept as listener records without key, ticket or proof material; a dial
// returns its own. Cancelling a local wait never cancels a remote action.
// Close is idempotent: it ends every handshake and session, cancels the
// context of every Authorize call in progress, and returns once they have
// returned.

var errPeersFull = fmt.Errorf("%w: MON open peers", presence.ErrPeerLimit)
var errPendingFull = fmt.Errorf("%w: pending MON peers", presence.ErrPeerLimit)

// ErrPeerDenied is the cause recorded for a peer the Authorize hook
// refused, or every peer when no hook is set.
var ErrPeerDenied = errors.New("ceph: MON peer not authorized")

// EntitySecrets is an entity's secret and, during rotation, its pending
// secret (HasPending).
type EntitySecrets struct {
	Secret     ceph.Key
	Pending    ceph.Key
	HasPending bool
}

// ServiceSecret is a service's current rotating secret and the lifetime
// of the tickets it seals.
type ServiceSecret struct {
	ID     uint64
	Secret ceph.Key
	TTL    time.Duration
}

// RotatingSecret is one rotating secret of a service.
type RotatingSecret struct {
	ID      uint64
	Secret  ceph.Key
	Expires time.Time
}

// KeyServer is the consumer's KeyServer state for AUTH_MODE_MON. Its
// methods run on handshake and session goroutines, possibly concurrently;
// they must not block on them.
type KeyServer interface {
	// StartSession keeps a nonzero global ID or assigns one for zero.
	// ceph.ErrMonAuthBusy refuses with -EBUSY, any other error with -EACCES.
	StartSession(entity ceph.EntityName, globalID uint64) (uint64, error)
	// Entity returns the entity's secrets; false for an unknown entity.
	Entity(entity ceph.EntityName) (EntitySecrets, bool)
	// UsedPendingKey reports that the server fell back to entity's pending
	// secret because the current one did not match (native
	// note_used_pending_key in CephxServiceHandler::handle_request). It is
	// called before the proof made with the pending secret is compared, so
	// the attempt may still be refused: it is not verified proof, and not a
	// completed rotation.
	UsedPendingKey(entity ceph.EntityName)
	// ServiceSecret is the current secret of a service (entity type).
	ServiceSecret(service uint32) (ServiceSecret, bool)
	// ServiceSecretByID is the secret of a service with exactly id.
	ServiceSecretByID(service uint32, id uint64) (ceph.Key, bool)
	// Caps is the entity's caps for a service; false without an entry.
	// A missing entry grants nothing regardless of the other results. Explicit MON
	// caps apply to both authentication and MON service tickets, preserving
	// the recorded MON authentication transcript.
	Caps(entity ceph.EntityName, service uint32) (allowAll bool, caps string, ok bool)
	// Rotating is the rotating set of the entity's own service type, in
	// ascending ID order, and its max version.
	Rotating(entity ceph.EntityName) ([]RotatingSecret, uint64, bool)
}

type keyServer struct{ KeyServer }

func publicEntity(n ceph.EntityName) ceph.EntityName { return ceph.EntityName{Type: n.Type, ID: n.ID} }

func (k keyServer) StartSession(n ceph.EntityName, id uint64) (uint64, error) {
	return k.KeyServer.StartSession(publicEntity(n), id)
}
func (k keyServer) Entity(n ceph.EntityName) (cephx.MonEntitySecrets, bool) {
	s, ok := k.KeyServer.Entity(publicEntity(n))
	out := cephx.MonEntitySecrets{Secret: cephx.FromKey(s.Secret)}
	if s.HasPending {
		out.Pending = cephx.FromKey(s.Pending)
	}
	return out, ok
}
func (k keyServer) UsedPendingKey(n ceph.EntityName) { k.KeyServer.UsedPendingKey(publicEntity(n)) }
func (k keyServer) ServiceSecret(service uint32) (cephx.MonServiceSecret, bool) {
	s, ok := k.KeyServer.ServiceSecret(service)
	return cephx.MonServiceSecret{ID: s.ID, Secret: cephx.FromKey(s.Secret), TTL: s.TTL}, ok
}
func (k keyServer) ServiceSecretByID(service uint32, id uint64) (cephx.Key, bool) {
	s, ok := k.KeyServer.ServiceSecretByID(service, id)
	return cephx.FromKey(s), ok
}
func (k keyServer) Caps(n ceph.EntityName, service uint32) (bool, string, bool) {
	return k.KeyServer.Caps(publicEntity(n), service)
}
func (k keyServer) Rotating(n ceph.EntityName) (cephx.RotatingSecrets, bool) {
	secrets, version, ok := k.KeyServer.Rotating(publicEntity(n))
	out := cephx.RotatingSecrets{MaxVersion: version}
	for _, s := range secrets {
		out.Keys = append(out.Keys, cephx.RotatingKey{ID: s.ID, Key: cephx.FromKey(s.Secret), Expires: s.Expires})
	}
	return out, ok
}

// PeerCaps are a ticket's caps: allow_all apart from the caps text,
// neither interpreted here.
type PeerCaps struct {
	AllowAll bool
	Text     string
}

// EndpointOptions configures NewEndpoint.
type EndpointOptions struct {
	// Rank is this monitor's rank: its messenger name MON(rank), sent as
	// the CLIENT_IDENT and SERVER_IDENT numeric name.
	Rank uint64
	// Addresses is this monitor's address vector (its MonMap entry), sent
	// in CLIENT_IDENT and SERVER_IDENT; a peer's target must be one of its
	// entries, and its msgr2 entry (with an endpoint) decides connection
	// races. That the entries reach the listener is the consumer's.
	Addresses      []ceph.Address
	ConnectionMode messenger.ConnectionMode
	// MonSecret returns the current mon. secret, used to build this
	// monitor's MON-peer authorizers and to verify a peer's.
	MonSecret func() (ceph.Key, bool)
	// MonPeerCaps and MonPeerTicketTTL are what this monitor's own MON
	// service ticket carries (native: the mon. entity's mon caps and
	// auth_service_ticket_ttl, default 1 h).
	MonPeerCaps      PeerCaps
	MonPeerTicketTTL time.Duration
	// KeyServer serves AUTH_MODE_MON to clients; Listen requires it.
	KeyServer KeyServer
	// InsecureGlobalIDReclaim is native
	// auth_allow_insecure_global_id_reclaim.
	InsecureGlobalIDReclaim bool
	// Authorize admits an authenticated, identified peer before it is
	// published (a new MON-peer session, accepted or dialed, or a client).
	// nil refuses every peer. It runs on the peer's handshake goroutine
	// (DialMon's for a dialed one); its ctx ends with the handshake or
	// Close.
	Authorize func(context.Context, PeerIdentity) error
	// Dial opens outgoing connections (default net.Dialer).
	Dial func(ctx context.Context, network, address string) (net.Conn, error)
	// Timeouts and bounds; zero selects the default. MaxBufferedMessages
	// and MaxBufferedBytes bound each peer's and MGR session's undelivered
	// inbound messages, each counting its segments plus 64 bytes. The byte
	// bound refuses a message only behind others: one MaxFrameSize admitted
	// is always queued when nothing is undelivered.
	HandshakeTimeout time.Duration // 10 s
	MaxHandshakes    int           // 16
	// MaxPeers bounds endpoint-wide slots, including setup reservations
	// (1..65536, default 256). Each accepted non-MON session (CLIENT, OSD, MDS
	// or MGR) takes one slot. MON connections share one slot per
	// messenger.LinkKey until the link ends. Closing the listener leaves
	// MON links alive, even those still waiting for Accept. Peer.Close
	// ends one link and Endpoint.Close ends all of them.
	MaxPeers            int
	MaxPendingPeers     int           // 1..MaxPeers, default min(16, MaxPeers).
	MaxBufferedMessages int           // 64
	MaxBufferedBytes    int           // 1 KiB to 1 GiB, default MaxFrameSize.
	MaxQueuedMessages   int           // 1024, per MON peer; also the sends in progress per client or MGR session
	MaxFrameSize        uint32        // 16 MiB
	KeepaliveInterval   time.Duration // 15 s
	KeepaliveTimeout    time.Duration // 45 s
}

// PeerIdentity is what a published peer's current session established.
// It holds no key or ticket material.
type PeerIdentity struct {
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
	Caps     PeerCaps
	// PresentedID is the peer's numeric name (a MON's rank from
	// CLIENT_IDENT or SERVER_IDENT, a client's CLIENT_IDENT gid). It is not
	// covered by authentication.
	PresentedID uint64
	// GlobalIDStatus is the AUTH_MODE_MON global-ID state of a client
	// (new_ok, reclaim_ok, ...); empty for a MON peer.
	GlobalIDStatus string
	Addresses      []ceph.Address
	Features       uint64
	ConnectionMode messenger.ConnectionMode
	// Lossless reports a MON-peer session; Dialed that this side
	// identified the session.
	Lossless, Dialed bool
	Remote           netip.AddrPort
}

// InboundMessage is one received message with owned segments and the
// generation of the session it arrived in. Peer.Next also decodes it.
// Decoded is the value of its type, which may alias the
// segments, or nil with DecodeErr saying why (ErrMessageType for a type
// this role does not decode, a version or malformed-content refusal
// otherwise). A refused message does not end the session.
type InboundMessage struct {
	Generation                             uint64
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte
	Decoded                                any
	DecodeErr                              error
}

// decoded fills m's Decoded and DecodeErr.
func (p *Peer) decoded(m InboundMessage) InboundMessage {
	v, err := decodeMessage(message.Message{Sequence: m.Sequence, Transaction: m.Transaction, Type: m.Type,
		Priority: m.Priority, Version: m.Version, CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle,
		Data: m.Data}, p.endpoint.options.MaxFrameSize)
	if err != nil {
		v = nil
	}
	m.Decoded, m.DecodeErr = v, err
	return m
}

// A lossy send returns only after Deliver has settled.
type clientSend struct {
	generation uint64
	err        error
	written    bool
}

func (s clientSend) Generation() uint64                  { return s.generation }
func (s clientSend) Done() <-chan struct{}               { ch := make(chan struct{}); close(ch); return ch }
func (s clientSend) State() (messenger.SendState, error) { return messenger.SendUncertain, s.err }
func (s clientSend) Result(context.Context) error        { return s.err }
func (s clientSend) WrittenIn() ([]uint64, uint64) {
	if s.written {
		return []uint64{s.generation}, 0
	}
	return nil, 0
}
func (s clientSend) AcknowledgedIn() uint64 { return 0 }

// Endpoint is one MON-role messenger. Its methods are safe for
// concurrent use.
type Endpoint struct {
	options  EndpointOptions
	mode     messenger.ConnectionMode
	lossless *messenger.Lossless

	// ctx ends with Close; setups joins manager dials and link retirement.
	ctx    context.Context
	cancel context.CancelFunc
	setups sync.WaitGroup

	mu        sync.Mutex
	closed    bool
	slots     map[ceph.Address]int // Reservations and live links per lossless registry key.
	clients   int                  // Includes client handshakes past admission.
	peers     map[*messenger.Link]*Peer
	listeners map[*Listener]struct{}
	mgrs      map[*MgrSession]struct{}
}

// NewEndpoint validates options and starts no I/O.
func NewEndpoint(options EndpointOptions) (*Endpoint, error) {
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
	bounds := daemoncore.Bounds{
		Handshakes: &options.MaxHandshakes, Peers: &options.MaxPeers, Pending: &options.MaxPendingPeers,
		Handshake: &options.HandshakeTimeout, Interval: &options.KeepaliveInterval, Timeout: &options.KeepaliveTimeout,
		Frame: &options.MaxFrameSize,
		Bytes: &options.MaxBufferedBytes, Buffered: &options.MaxBufferedMessages, Queued: &options.MaxQueuedMessages,
	}
	if err := bounds.Resolve(daemoncore.Options{KeepaliveInterval: 15 * time.Second, KeepaliveTimeout: 45 * time.Second, MaxFrameSize: 16 << 20}); err != nil {
		return nil, err
	}
	if options.MonPeerTicketTTL < 0 {
		return nil, errors.New("ceph: invalid MON peer ticket TTL")
	}
	if options.Dial == nil {
		var d net.Dialer
		options.Dial = d.DialContext
	}
	e := &Endpoint{options: options, mode: mode, slots: make(map[ceph.Address]int), peers: make(map[*messenger.Link]*Peer), listeners: make(map[*Listener]struct{}), mgrs: make(map[*MgrSession]struct{})}
	lossless, err := messenger.NewLossless(messenger.LosslessConfig{
		Self: uint8(ceph.EntityTypeMon), PeerType: uint8(ceph.EntityTypeMon), Name: options.Rank,
		Addresses: slices.Clone(options.Addresses), Supported: policy.MonPeerFeatures, Required: policy.MonPeerRequiredFeatures,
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

func (e *Endpoint) monPeerAuth() (messenger.Authenticator, error) {
	secret, ok := e.options.MonSecret()
	if !ok {
		return nil, errors.New("ceph: no mon. secret")
	}
	a, err := cephx.NewMonPeerAuthorizer(cephx.FromKey(secret), cephx.AuthorizerTicket{AllowAll: e.options.MonPeerCaps.AllowAll, Caps: e.options.MonPeerCaps.Text, TTL: e.options.MonPeerTicketTTL})
	if err != nil {
		return nil, err
	}
	return policy.MonRoleAuth(a, e.options.Rank), nil
}

func (e *Endpoint) dialAddress(ctx context.Context, a ceph.Address) (net.Conn, error) {
	return e.options.Dial(ctx, "tcp", a.Endpoint.String())
}

func (e *Endpoint) monSecret() (cephx.Key, bool) {
	k, ok := e.options.MonSecret()
	return cephx.FromKey(k), ok
}

// Simultaneous dials, accepts and reconnects for the same lossless link
// share one slot. The link takes its own reference before setup returns.
func (e *Endpoint) reserveMon(key ceph.Address) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return messenger.ErrClosed
	}
	if e.slots[key] == 0 && len(e.slots)+e.clients >= e.options.MaxPeers {
		return errPeersFull
	}
	e.slots[key]++
	return nil
}

func (e *Endpoint) releaseMon(key ceph.Address, link *messenger.Link) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if link != nil {
		// Close and the Done watcher race to retire the link.
		if e.peers[link] == nil {
			return
		}
		delete(e.peers, link)
	}
	e.slots[key]--
	if e.slots[key] == 0 {
		delete(e.slots, key)
	}
}

// peerFor retains one slot reference per admitted link, even if a crossed
// dial ends without returning the Peer to its caller.
func (e *Endpoint) peerFor(l *messenger.Link, key ceph.Address) (*Peer, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		l.Close()
		return nil, messenger.ErrClosed
	}
	p := e.peers[l]
	if p == nil {
		e.slots[key]++
		p = &Peer{endpoint: e, link: l, key: key}
		e.peers[l] = p
		e.setups.Add(1)
		go func() {
			defer e.setups.Done()
			<-l.Done()
			e.releaseMon(key, l)
		}()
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
// wrapping ErrPeerDenied. A new link reserves a slot before dialing.
// The vector must contain a valid msgr2 endpoint. A new key at MaxPeers
// returns an error wrapping presence.ErrPeerLimit. If an incoming connection
// takes over a canceled dial, the admitted link retains its slot. A later
// DialMon for that key returns the link's Peer.
func (e *Endpoint) DialMon(ctx context.Context, addresses []ceph.Address) (*Peer, error) {
	addresses = slices.Clone(addresses)
	key := messenger.LinkKey(addresses)
	if key.Type != 2 || !key.Endpoint.IsValid() {
		return nil, errors.New("ceph: MON peer needs a msgr2 address with an endpoint")
	}
	if err := e.reserveMon(key); err != nil {
		return nil, err
	}
	defer e.releaseMon(key, nil)
	l, err := e.lossless.Dial(ctx, addresses, func(ctx context.Context, id messenger.LinkIdentity) error {
		if e.options.Authorize == nil {
			return ErrPeerDenied
		}
		identity := linkIdentity(id, connect.Mode(e.options.ConnectionMode))
		identity.Generation = 0
		if err := e.options.Authorize(ctx, identity); err != nil {
			return fmt.Errorf("%w: %w", ErrPeerDenied, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.peerFor(l, key)
}

// Close is idempotent: it closes every listener, session (MON peer,
// client, mon-mgrc) and dial of the endpoint, refuses new ones with
// messenger.ErrClosed, and returns once their workers (and the Authorize calls it
// canceled) have returned.
func (e *Endpoint) Close() error {
	e.mu.Lock()
	e.closed = true
	listeners := make([]*Listener, 0, len(e.listeners))
	for l := range e.listeners {
		listeners = append(listeners, l)
	}
	e.mu.Unlock()
	e.cancel()
	for _, l := range listeners {
		_ = l.Close()
	}
	e.lossless.Close()
	e.setups.Wait()
	e.mu.Lock()
	mgrs := make([]*MgrSession, 0, len(e.mgrs))
	for s := range e.mgrs {
		mgrs = append(mgrs, s)
	}
	e.mu.Unlock()
	for _, s := range mgrs {
		_ = s.Close()
	}
	return nil
}

// Peer is one published session: a MON peer's lossless session, which
// outlives its transports, or a client's stateless one.
type Peer struct {
	key      ceph.Address
	endpoint *Endpoint
	link     *messenger.Link

	// Stateless sessions only.
	session  *messenger.Session
	identity PeerIdentity
	auth     *cephx.MonAuthServer
	authMu   sync.Mutex
	sends    chan struct{} // admitStatelessSend slots
	mu       sync.Mutex
	changed  chan struct{}
	queue    []InboundMessage
	sizes    []int
	bytes    int
	err      error
}

// Identity returns the current session's identity; slices are copies.
func (p *Peer) Identity() PeerIdentity {
	if p.link == nil {
		id := p.identity
		id.Addresses = slices.Clone(id.Addresses)
		return id
	}
	return linkIdentity(p.link.Identity(), connect.Mode(p.endpoint.options.ConnectionMode))
}

func linkIdentity(id messenger.LinkIdentity, mode messenger.ConnectionMode) PeerIdentity {
	out := PeerIdentity{
		Generation: id.Generation, EntityType: ceph.EntityTypeMon, Entity: ceph.EntityName{Type: ceph.EntityTypeMon, ID: ""}.String(),
		PresentedID: id.PeerID, Addresses: daemon.DetachedAddresses(id.Addresses), Features: id.Features,
		ConnectionMode: mode, Lossless: true, Dialed: id.Dialed,
	}
	if !id.Dialed {
		out.Caps = PeerCaps{AllowAll: policy.PeerTicket(id.Auth).AllowAll, Text: policy.PeerTicket(id.Auth).Caps}
	}
	return out
}

// Next returns the oldest undelivered inbound message; accepted messages
// drain before the terminal cause. ctx bounds only this wait.
func (p *Peer) Next(ctx context.Context) (InboundMessage, error) {
	if p.link != nil {
		m, err := p.link.Next(ctx)
		if err != nil {
			return InboundMessage{}, err
		}
		d := m.Message
		return p.decoded(InboundMessage{Generation: m.Generation, Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type,
			Priority: d.Priority, Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data}), nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return InboundMessage{}, err
		}
		done := ctx.Done()
		p.mu.Lock()
		if daemon.Signaled(done) {
			p.mu.Unlock()
			return InboundMessage{}, ctx.Err()
		}
		if len(p.queue) > 0 {
			m := p.queue[0]
			p.queue[0] = InboundMessage{}
			p.queue = p.queue[1:]
			p.bytes -= p.sizes[0]
			p.sizes = p.sizes[1:]
			p.mu.Unlock()
			return p.decoded(m), nil
		}
		err, changed := p.err, p.changed
		p.mu.Unlock()
		if err != nil {
			return InboundMessage{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return InboundMessage{}, ctx.Err()
		}
	}
}

// Send queues m for the session of generation (see the package comment).
// ctx bounds only the decision to queue (a MON peer) or the write's start
// (a client). For a client, WrittenIn reports the generation only for
// a complete write. A partial write can leave WrittenIn empty with
// SendUncertain because the connection does not track acknowledgements.
func (p *Peer) Send(ctx context.Context, generation uint64, m presence.OutboundMessage) (presence.Send, error) {
	data := message.Message{Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version,
		CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle, Data: m.Data}
	if p.link != nil {
		o, err := p.link.Send(ctx, generation, data)
		if err != nil {
			return nil, err
		}
		return o, nil
	}
	if generation != p.identity.Generation {
		return nil, fmt.Errorf("%w: %w", messenger.ErrNotSent, messenger.ErrStaleGeneration)
	}
	if err := frameFits(data, p.endpoint.options.MaxFrameSize); err != nil {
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
		return clientSend{generation: generation, written: true, err: &messenger.OutcomeUnknownError{Cause: errors.New("ceph: written to a client session without acknowledgement tracking")}}, nil
	case errors.Is(err, messenger.ErrNotSent):
		return nil, err
	}
	return clientSend{generation: generation, err: err}, nil
}

// CephX answers one in-session CephX request of a client (the auth_payload
// of its CEPH_MSG_AUTH) with the result bytes and status native puts in
// MAuthReply, under the session's AUTH_MODE_MON state. A MON peer has none
// (status -EACCES).
func (p *Peer) CephX(request []byte) ([]byte, int32) {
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
func (p *Peer) Break() {
	if p.link != nil {
		p.link.Break()
		return
	}
	p.session.Fail(errors.New("ceph: transport broken locally"))
}

// Done is closed when the session ended; Err is then its cause.
func (p *Peer) Done() <-chan struct{} {
	if p.link != nil {
		return p.link.Done()
	}
	return p.session.Done()
}

// Err is the terminal cause, nil while open.
func (p *Peer) Err() error {
	if p.link != nil {
		return p.link.Err()
	}
	return p.session.Err()
}

// State reports lossless counters or the client session's generation and status.
func (p *Peer) State() presence.LinkState {
	if p.link != nil {
		return daemoncore.LinkState(p.link)
	}
	err := p.session.Err()
	return presence.LinkState{Generation: p.identity.Generation, Closed: err != nil, Ready: err == nil, Err: err}
}

// Close is idempotent and ends the session; a MON peer's queued messages
// finish as not sent and written ones as uncertain.
func (p *Peer) Close() error {
	if p.link != nil {
		p.link.Close()
		p.endpoint.releaseMon(p.key, p.link)
		return nil
	}
	p.session.Fail(messenger.ErrClosed)
	p.session.Wait()
	return nil
}

func (p *Peer) enqueue(m message.Message) error {
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	options := p.endpoint.options
	if len(p.queue) >= options.MaxBufferedMessages || len(p.queue) > 0 && p.bytes+size > options.MaxBufferedBytes {
		return fmt.Errorf("%w: %w", messenger.ErrLinkOverflow, wire.ErrLimit)
	}
	p.queue = append(p.queue, InboundMessage{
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

func (p *Peer) closed(err error) {
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
}

// ListenerState is a local view without I/O.
type ListenerState struct {
	Closed     bool
	Err        error
	Bound      net.Addr
	Handshakes int
	// Open counts endpoint-wide MaxPeers slots including reservations.
	// It counts each accepted non-MON session and each MON messenger.LinkKey once.
	// A MON slot survives listener closure until the link ends.
	Open      int
	Pending   int
	Accepted  uint64 // Published sessions (new MON-peer sessions and clients).
	Continued uint64 // Connections that reused a MON link, including crossed dials.
	Refused   uint64
	Failed    uint64
	Recent    []presence.ListenerRefusal
}

// Listener accepts connections for an Endpoint. Its methods are safe
// for concurrent use.
type Listener struct {
	endpoint *Endpoint
	listener net.Listener
	policy   messenger.AcceptPolicy
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu        sync.Mutex
	changed   chan struct{}
	closed    bool
	failure   error
	admission daemoncore.AdmissionLog
	// reserved counts handshakes holding a pending slot from admission to
	// publication, so len(pending)+reserved never exceeds MaxPendingPeers.
	reserved  int
	pending   []*Peer
	clients   map[*Peer]struct{}
	accepted  uint64
	continued uint64
}

// Listen starts accepting on listener, which the consumer bound and Listen
// owns from then on.
func (e *Endpoint) Listen(listener net.Listener) (*Listener, error) {
	if listener == nil {
		return nil, errors.New("ceph: MON listener requires a bound listener")
	}
	if e.options.KeyServer == nil {
		_ = listener.Close()
		return nil, errors.New("ceph: MON listener requires a key server")
	}
	o := e.options
	ctx, cancel := context.WithCancel(context.Background())
	l := &Listener{endpoint: e, listener: listener, ctx: ctx, cancel: cancel, changed: make(chan struct{}), clients: make(map[*Peer]struct{})}
	l.policy = messenger.AcceptPolicy{
		Self: uint8(ceph.EntityTypeMon), ServerID: o.Rank, Addresses: slices.Clone(o.Addresses),
		Peers: map[uint8]messenger.AcceptPeerFeatures{
			uint8(ceph.EntityTypeMon):    {Supported: policy.MonPeerFeatures, Required: policy.MonPeerRequiredFeatures},
			uint8(ceph.EntityTypeClient): {Supported: policy.MonClientPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
			uint8(ceph.EntityTypeOSD):    {Supported: policy.MonOSDPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
			uint8(ceph.EntityTypeMDS):    {Supported: policy.MonMDSPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
			uint8(ceph.EntityTypeMgr):    {Supported: policy.MonMgrPeerFeatures, Required: policy.MonClientPeerRequiredFeatures},
		},
		Mode: e.mode, Verifier: policy.MonVerifier(e.monSecret, keyServer{o.KeyServer}, o.InsecureGlobalIDReclaim),
		HandshakeLimit: min(64<<10, o.MaxFrameSize), MessageLimit: o.MaxFrameSize,
		GlobalSeq: e.lossless.NextGlobalSeq, CheckIdentity: checkIdentity, Lossless: e.lossless,
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		cancel()
		_ = listener.Close()
		return nil, messenger.ErrClosed
	}
	e.listeners[l] = struct{}{}
	l.wg.Add(1)
	e.mu.Unlock()
	go l.serve()
	return l, nil
}

// checkIdentity binds a MON peer's ticket to its HELLO type: mon. with
// global ID 0. Like the stock MON (Monitor::ms_handle_fast_authentication),
// it does not bind any other HELLO type to the ticket's entity: a daemon's
// startup MonClient (MonClient::get_monmap_and_config) connects through a
// CLIENT messenger with its own osd., mds. or mgr. ticket, and the session
// is a client session under that name; an OSD, MDS or MGR messenger is a
// service session of that type under the ticket's name. The presented
// numeric name is reported, not bound.
func checkIdentity(p messenger.AcceptedPeer) error {
	t := policy.PeerTicket(p.Auth)
	if p.PeerType == uint8(ceph.EntityTypeMon) && (t.EntityType != ceph.EntityTypeMon || t.EntityID != "" || t.GlobalID != 0) {
		return fmt.Errorf("%w: a MON peer's ticket must be mon. with global ID 0", messenger.ErrPeerIdentity)
	}
	return nil
}

func (l *Listener) signal() { close(l.changed); l.changed = make(chan struct{}) } // mu held

func (l *Listener) record(r presence.ListenerRefusal) {
	l.admission.Record(r)
	l.signal()
}

func (l *Listener) serve() {
	l.admission.Serve(daemoncore.Loop{Listener: l.listener, Max: l.endpoint.options.MaxHandshakes, Mu: &l.mu, Workers: &l.wg, Closed: &l.closed, Failure: &l.failure, Signal: l.signal, Cancel: l.cancel, Handshake: l.handshake})
}

func (l *Listener) identity(peer messenger.AcceptedPeer, remote netip.AddrPort) PeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	id := PeerIdentity{
		Generation: peer.ServerGlobalSeq, EntityType: uint32(peer.PeerType), Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(),
		GlobalID: t.GlobalID, Caps: PeerCaps{AllowAll: t.AllowAll, Text: t.Caps}, PresentedID: peer.PeerID,
		Addresses: daemon.DetachedAddresses(peer.Addresses), Features: peer.Features, ConnectionMode: connect.Mode(l.endpoint.options.ConnectionMode),
		Lossless: peer.PeerType == uint8(ceph.EntityTypeMon), Remote: remote,
	}
	if policy.MonAuthServer(peer) != nil {
		id.GlobalIDStatus = policy.MonAuthServer(peer).GlobalIDStatus().String()
	}
	return id
}

func (l *Listener) handshake(conn net.Conn) {
	defer l.wg.Done()
	remote := daemoncore.RemoteOf(conn)
	accept := l.policy
	// Before SERVER_IDENT, Authorize reserves an endpoint slot for the
	// MON's lossless key. A continuing link shares its existing slot.
	// The first successful setup takes the link's own reference to that slot.
	//
	// The listener separately reserves pending queue space for new
	// sessions. A live MON link skips that reservation. If it ends before
	// the claim, publication checks MaxPendingPeers for its replacement.
	var monKey *ceph.Address
	clientSlot := false
	release := func() { l.endpoint.mu.Lock(); l.endpoint.clients--; l.endpoint.mu.Unlock() }
	defer func() {
		if monKey != nil {
			l.endpoint.releaseMon(*monKey, nil)
		}
		if clientSlot {
			release()
		}
	}()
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
				return errPendingFull
			}
		}
		if peer.PeerType == uint8(ceph.EntityTypeMon) {
			key := messenger.LinkKey(peer.Addresses)
			if err := l.endpoint.reserveMon(key); err != nil {
				return err
			}
			monKey = &key
		} else {
			e := l.endpoint
			e.mu.Lock()
			if e.clients+len(e.slots) < e.options.MaxPeers {
				e.clients++
				clientSlot = true
			}
			e.mu.Unlock()
			if !clientSlot {
				return errPeersFull
			}
		}
		if l.endpoint.options.Authorize == nil {
			return ErrPeerDenied
		}
		id := l.identity(peer, remote)
		id.Generation = 0
		if err := l.endpoint.options.Authorize(ctx, id); err != nil {
			return fmt.Errorf("%w: %w", ErrPeerDenied, err)
		}
		return nil
	}
	accept.Timeout = l.endpoint.options.HandshakeTimeout
	transport, peer, err := messenger.Accept(l.ctx, conn, accept)
	var published *Peer
	if err == nil && peer.Link != nil {
		// A crossed CLIENT_IDENT can complete the first admission of a
		// dialed link after the dialer has canceled. Retain the link's
		// slot even when the listener has no new Peer to enqueue.
		published, err = l.endpoint.peerFor(peer.Link, messenger.LinkKey(peer.Addresses))
		if err == nil && !peer.Published {
			l.mu.Lock()
			if reserved {
				l.reserved--
			}
			l.admission.Finish()
			l.continued++
			l.signal()
			l.mu.Unlock()
			return
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.admission.Finish()
	if reserved {
		l.reserved--
	}
	if err == nil && (l.closed || (!reserved && len(l.pending)+l.reserved >= l.endpoint.options.MaxPendingPeers)) {
		if transport != nil {
			_ = transport.Conn.Close()
		}
		if published != nil {
			published.link.Close()
		}
		cause := messenger.ErrClosed
		if !l.closed {
			cause = errPendingFull
		}
		err = &messenger.AcceptError{Stage: "admission", Err: cause}
	}
	if err != nil {
		l.record(daemoncore.AcceptRefusal(remote, peer, err))
		return
	}
	if published == nil {
		p := &Peer{endpoint: l.endpoint, identity: l.identity(peer, remote), auth: policy.MonAuthServer(peer), sends: make(chan struct{}, l.endpoint.options.MaxQueuedMessages), changed: make(chan struct{})}
		o := l.endpoint.options
		config := messenger.Config{WriteTimeout: o.HandshakeTimeout, KeepaliveInterval: o.KeepaliveInterval, KeepaliveTimeout: o.KeepaliveTimeout}
		config.OnMessage = p.enqueue
		config.OnClose = p.closed
		p.session = messenger.New(transport, config)
		clientSlot = false
		l.clients[p] = struct{}{}
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			<-p.session.Done()
			p.session.Wait()
			l.mu.Lock()
			delete(l.clients, p)
			release()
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
func (l *Listener) Accept(ctx context.Context) (*Peer, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		done := ctx.Done()
		l.mu.Lock()
		if daemon.Signaled(done) {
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

func (l *Listener) terminalLocked() error {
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
func (l *Listener) WaitRefusal(ctx context.Context, after uint64) (presence.ListenerRefusal, error) {
	return l.admission.Wait(ctx, after, &l.mu, l.terminalLocked, &l.changed)
}

// State returns a local snapshot.
func (l *Listener) State() ListenerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.endpoint.mu.Lock()
	open := len(l.endpoint.slots) + l.endpoint.clients
	l.endpoint.mu.Unlock()
	return ListenerState{Open: open,
		Closed: l.closed, Err: l.failure, Bound: l.listener.Addr(), Handshakes: l.admission.Handshakes, Pending: len(l.pending),
		Accepted: l.accepted, Continued: l.continued, Refused: l.admission.Refused, Failed: l.admission.Failed, Recent: slices.Clone(l.admission.Recent),
	}
}

// Close is idempotent: it closes the listener, its handshakes and its
// client sessions, and returns once their workers have. MON-peer sessions
// belong to the endpoint and stay.
func (l *Listener) Close() error {
	l.mu.Lock()
	l.closed = true
	clients := make([]*Peer, 0, len(l.clients))
	for p := range l.clients {
		clients = append(clients, p)
	}
	l.signal()
	l.mu.Unlock()
	l.cancel()
	_ = l.listener.Close()
	for _, p := range clients {
		p.session.Fail(messenger.ErrClosed)
	}
	l.wg.Wait()
	l.endpoint.mu.Lock()
	delete(l.endpoint.listeners, l)
	l.endpoint.mu.Unlock()
	return nil
}

// MgrSession is the lossy mon-mgrc session to a MGR. Its undelivered
// inbound messages are bounded by MaxBufferedMessages and
// MaxBufferedBytes, as a client's are; overflow ends it with
// messenger.ErrLinkOverflow.
type MgrSession struct {
	endpoint *Endpoint
	session  *messenger.Session
	features uint64
	maxFrame uint32
	sends    chan struct{} // admitStatelessSend slots
	mu       sync.Mutex
	changed  chan struct{}
	queue    []InboundMessage
	sizes    []int
	bytes    int
	err      error
}

// DialManager connects the mon-mgrc messenger to a MGR (see presence.ManagerDial). ctx
// and Close both end the dial; the session it returns ends with Close.
func (e *Endpoint) DialManager(ctx context.Context, dial presence.ManagerDial) (*MgrSession, error) {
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
	var s *MgrSession
	var err error
	for _, target := range slices.Clone(dial.Addresses) {
		if target.Type != 2 {
			continue
		}
		s, err = e.dialMgr(ctx, dial, target)
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	if err == nil && s == nil {
		err = errors.New("ceph: no msgr2 MGR address")
	}
	if err != nil && e.ctx.Err() != nil && !errors.Is(err, messenger.ErrClosed) {
		err = fmt.Errorf("%w: %w", messenger.ErrClosed, err)
	}
	return s, err
}

func (e *Endpoint) dialMgr(ctx context.Context, dial presence.ManagerDial, target ceph.Address) (*MgrSession, error) {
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

	conn, err := e.options.Dial(ctx, "tcp", target.Endpoint.String())
	if err != nil {
		return nil, err
	}
	var peerID *uint64
	if dial.GlobalID != 0 {
		peerID = policy.PeerID(dial.GlobalID)
	}
	t, err := policy.HandshakeMonMgrc(ctx, conn, policy.DialOptions{Target: target,
		Instance: instance,
		PeerID:   peerID,
		Auth:     policy.MonRoleAuth(a, e.options.Rank),
		Mode:     e.mode,
		Limit:    e.options.MaxFrameSize,
		Timeout:  e.options.HandshakeTimeout})
	if err != nil {
		return nil, err
	}
	s := &MgrSession{endpoint: e, features: t.Features, maxFrame: e.options.MaxFrameSize, sends: make(chan struct{}, e.options.MaxQueuedMessages), changed: make(chan struct{})}
	s.session = messenger.New(t, messenger.Config{OnMessage: s.enqueue, OnClose: s.closed, WriteTimeout: e.options.HandshakeTimeout, KeepaliveInterval: e.options.KeepaliveInterval, KeepaliveTimeout: e.options.KeepaliveTimeout})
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

func (s *MgrSession) enqueue(m message.Message) error {
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	s.mu.Lock()
	defer s.mu.Unlock()
	options := s.endpoint.options
	if len(s.queue) >= options.MaxBufferedMessages || len(s.queue) > 0 && s.bytes+size > options.MaxBufferedBytes {
		return fmt.Errorf("%w: %w", messenger.ErrLinkOverflow, wire.ErrLimit)
	}
	s.queue = append(s.queue, InboundMessage{Sequence: m.Sequence, Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version,
		CompatVersion: m.CompatVersion, Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data)})
	s.sizes = append(s.sizes, size)
	s.bytes += size
	close(s.changed)
	s.changed = make(chan struct{})
	return nil
}

func (s *MgrSession) closed(err error) {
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
func (s *MgrSession) Features() uint64 { return s.features }

// Next returns the oldest undelivered message from the MGR. A canceled
// ctx consumes nothing.
func (s *MgrSession) Next(ctx context.Context) (InboundMessage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return InboundMessage{}, err
		}
		done := ctx.Done()
		s.mu.Lock()
		if daemon.Signaled(done) {
			s.mu.Unlock()
			return InboundMessage{}, ctx.Err()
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
			return InboundMessage{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return InboundMessage{}, ctx.Err()
		}
	}
}

// Send writes m: nil once written (the session is lossy, so delivery stays
// unconfirmed), an error wrapping messenger.ErrNotSent when never started, or an
// *messenger.OutcomeUnknownError.
func (s *MgrSession) Send(ctx context.Context, m presence.OutboundMessage) error {
	data := message.Message{Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version,
		CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle, Data: m.Data}
	if err := frameFits(data, s.maxFrame); err != nil {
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
		return nil, daemon.NotSent(err)
	}
	if err := s.Err(); err != nil {
		return nil, daemon.NotSent(err)
	}
	select {
	case slots <- struct{}{}:
		return func() { <-slots }, nil
	case <-ctx.Done():
		return nil, daemon.NotSent(ctx.Err())
	case <-s.Done():
		return nil, daemon.NotSent(s.Err())
	}
}

// frameFits refuses, before a stateless session would start the write
// and fail it locally (failing the session), a message whose frame exceeds
// limit.
func frameFits(m message.Message, limit uint32) error {
	if m.FrameSize() > uint64(limit) {
		return fmt.Errorf("%w: message frame exceeds MaxFrameSize: %w", messenger.ErrNotSent, messenger.ErrLimitExceeded)
	}
	return nil
}

// Done is closed when the session ended; Err is then its cause.
func (s *MgrSession) Done() <-chan struct{} { return s.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (s *MgrSession) Err() error { return s.session.Err() }

// Close is idempotent.
func (s *MgrSession) Close() error {
	s.session.Fail(messenger.ErrClosed)
	s.session.Wait()
	return nil
}
