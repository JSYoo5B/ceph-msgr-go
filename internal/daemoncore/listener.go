package daemoncore

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Listener accepts daemon and client sessions for one daemon. The MDS
// messenger (mds.Daemon.Serve) holds one without a socket of its own for its
// MGR command peers (CommandListener). Its methods are safe for concurrent
// use.
type Listener struct {
	*Stateless[*presence.Peer]
	options      presence.ListenerOptions
	commandsOnly bool
	last         presence.PeerIdentity
}

// ListenerRole is what a daemon role's listener presents and admits: its
// HELLO entity type, the SERVER_IDENT numeric name of each handshake and
// the peer types with their SERVER_IDENT masks.
type ListenerRole struct {
	Self     uint8
	ServerID func() uint64
	Peers    map[uint8]messenger.AcceptPeerFeatures
}

// ListenerHost is the daemon a Listener belongs to, as the daemon role that
// opens the listener supplies it from its daemon core. Verifier verifies
// each peer's authorizer with the daemon's rotating secrets of the role's
// service; GlobalSeq allocates the global sequence the daemon's accepted
// connections share; KeepaliveInterval, KeepaliveTimeout and MaxFrameSize
// are the daemon's, the defaults of the listener's own. Acceptor prepares
// the listener's registration with the daemon: publish registers it and
// runs start under the daemon's lock, or returns false once the daemon has
// closed or failed; the daemon's Close and failure then end it with
// shutdown or close; remove unregisters it once close has joined it.
type ListenerHost struct {
	Verifier                            func(peerType uint8, mode messenger.ConnectionMode) messenger.Verifier
	GlobalSeq                           func() uint64
	KeepaliveInterval, KeepaliveTimeout time.Duration
	MaxFrameSize                        uint32
	Acceptor                            func(start func(), shutdown func(error), close func() error) (publish func() bool, remove func())
}

func (l *Listener) check(ctx context.Context, peer messenger.AcceptedPeer, info Connection) error {
	if l.options.Authorize == nil {
		return presence.ErrPeerDenied
	}
	identity := l.identity(peer, info.ServerID, info.Remote)
	identity.Generation = 0
	if err := l.options.Authorize(ctx, identity); err != nil {
		return fmt.Errorf("%w: %w", presence.ErrPeerDenied, err)
	}
	return nil
}

func (l *Listener) identity(peer messenger.AcceptedPeer, serverID uint64, remote netip.AddrPort) presence.PeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	return presence.PeerIdentity{
		Generation: peer.ServerGlobalSeq, EntityType: t.EntityType, Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID,
		SecretID: t.SecretID, TicketExpires: t.Expires, Caps: presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps},
		MgrGlobalID: serverID, Addresses: daemon.DetachedAddresses(peer.Addresses), Target: peer.Target,
		PeerID: peer.PeerID, PeerGlobalSeq: peer.PeerGlobalSeq, PeerSupported: peer.PeerSupported,
		PeerRequired: peer.PeerRequired, PeerFlags: peer.PeerFlags, PeerCookie: peer.PeerCookie,
		Features: peer.Features, ConnectionMode: connect.Mode(l.options.ConnectionMode), Remote: remote,
	}
}

func (l *Listener) bind(transport *messenger.Transport, peer messenger.AcceptedPeer, info Connection) (*presence.Peer, *messenger.Session) {
	l.last = l.identity(peer, info.ServerID, info.Remote)
	config := messenger.Config{WriteTimeout: l.options.HandshakeTimeout, KeepaliveInterval: l.options.KeepaliveInterval, KeepaliveTimeout: l.options.KeepaliveTimeout}
	return daemon.BindPeer[presence.ListenerOptions, presence.PeerIdentity, presence.Peer](l.options, l.last, l.commandsOnly, transport, config)
}

func (l *Listener) initialize(accept messenger.AcceptPolicy, serverID func() uint64) {
	o := l.options
	l.Stateless = NewStateless(StatelessConfig[*presence.Peer]{Listener: o.Listener, Policy: accept, ServerID: serverID, MaxHandshakes: o.MaxHandshakes, MaxPeers: o.MaxPeers, MaxPendingPeers: o.MaxPendingPeers, LimitError: presence.ErrPeerLimit, Authorize: l.check, Bind: l.bind})
}

// State returns a local snapshot.
func (l *Listener) State() presence.ListenerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.countsLocked()
	s.Advertised = slices.Clone(l.options.Addresses)
	s.LastAccepted = l.last
	s.LastAccepted.Addresses = slices.Clone(l.last.Addresses)
	return s
}

// CommandListener is a Listener without a socket of its own, on which
// only MCommand is decoded: a role that runs its own handshakes (the MDS
// messenger) hands it each MGR command peer. Its methods are safe for
// concurrent use.
type CommandListener struct{ l *Listener }

// Authorize reserves a publication slot for an authenticated command peer
// presented as serverID, then asks the Authorize hook; *reserved reports
// the reservation, which Finish releases.
func (c *CommandListener) Authorize(ctx context.Context, peer messenger.AcceptedPeer, serverID uint64, remote netip.AddrPort, reserved *bool) error {
	return c.l.authorize(ctx, peer, Connection{ServerID: serverID, Remote: remote}, reserved)
}

// Finish ends one command handshake: it releases the reservation and
// publishes the session of an admitted peer, returning the handshake's
// cause when no session was published.
func (c *CommandListener) Finish(transport *messenger.Transport, peer messenger.AcceptedPeer, serverID uint64, remote netip.AddrPort, reserved bool, err error) error {
	c.l.mu.Lock()
	defer c.l.mu.Unlock()
	return c.l.finishLocked(transport, peer, Connection{ServerID: serverID, Remote: remote}, reserved, err)
}

// Accept returns the next published command session, as Listener.Accept.
func (c *CommandListener) Accept(ctx context.Context) (*presence.Peer, error) { return c.l.Accept(ctx) }

// State returns a local snapshot.
func (c *CommandListener) State() presence.ListenerState { return c.l.State() }

// Shutdown ends every command session without joining their workers.
func (c *CommandListener) Shutdown(cause error) { c.l.shutdown(cause) }

// Join returns once every command session worker and any Authorize call in
// progress has ended.
func (c *CommandListener) Join() { c.l.wg.Wait() }

// Listen starts accepting sessions on options.Listener as role presents
// the daemon of host. host.Verifier, the daemon's rotating secrets of the
// role's service, verifies each authorizer, so a peer can be admitted only once WaitRotatingKeys has
// returned a set holding its ticket's secret ID. Closing the daemon closes
// the listener and waits for its workers: a Listen racing the daemon's
// Close or failure either returns messenger.ErrClosed or a listener that
// the daemon has closed, never one whose worker outlives the daemon's
// Close. host.Verifier, host.GlobalSeq, host.Acceptor, the publish
// function it returns and role.ServerID are required: without one, Listen
// closes options.Listener and returns an error.
func Listen(host ListenerHost, options presence.ListenerOptions, role ListenerRole) (*Listener, error) {
	if options.Listener == nil {
		return nil, errors.New("ceph: MGR listener requires a bound listener")
	}
	fail := func(err error) (*Listener, error) {
		_ = options.Listener.Close()
		return nil, err
	}
	if host.Verifier == nil || host.GlobalSeq == nil || host.Acceptor == nil || role.ServerID == nil {
		return fail(errors.New("ceph: MGR listener requires the host's Verifier, GlobalSeq and Acceptor and the role's ServerID"))
	}
	mode := connect.Mode(options.ConnectionMode)
	if mode == 0 {
		return fail(errors.New("ceph: invalid connection mode"))
	}
	if len(options.Addresses) == 0 || len(options.Addresses) > 16 {
		return fail(errors.New("ceph: MGR listener needs 1 to 16 advertised addresses"))
	}
	for _, a := range options.Addresses {
		if a.Type != ceph.AddressMsgr2 || !a.Endpoint.IsValid() {
			return fail(errors.New("ceph: every advertised MGR address must be a msgr2 address with an endpoint"))
		}
	}
	options.Addresses = slices.Clone(options.Addresses)
	bounds := Bounds{
		Handshakes: &options.MaxHandshakes, Peers: &options.MaxPeers, Pending: &options.MaxPendingPeers,
		Handshake: &options.HandshakeTimeout, Interval: &options.KeepaliveInterval, Timeout: &options.KeepaliveTimeout,
		Frame: &options.MaxFrameSize,
		Bytes: &options.MaxBufferedBytes, Buffered: &options.MaxBufferedMessages,
	}
	if err := bounds.Resolve(Options{KeepaliveInterval: host.KeepaliveInterval, KeepaliveTimeout: host.KeepaliveTimeout, MaxFrameSize: host.MaxFrameSize}); err != nil {
		return fail(err)
	}
	l := &Listener{options: options}
	accept := messenger.AcceptPolicy{
		Timeout: options.HandshakeTimeout,
		Self:    role.Self, Addresses: slices.Clone(options.Addresses),
		Peers:    role.Peers,
		Mode:     mode,
		Verifier: host.Verifier, CheckIdentity: policy.CheckIdentity(policy.BindOSD),
		HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		GlobalSeq: host.GlobalSeq,
	}
	l.initialize(accept, role.ServerID)
	if err := l.Register(host.Acceptor); err != nil {
		return fail(err)
	}
	return l, nil
}

// NewCommandListener accepts peers from the MDS messenger's socket.
func NewCommandListener(options presence.ListenerOptions) *CommandListener {
	l := &Listener{options: options, commandsOnly: true}
	l.initialize(messenger.AcceptPolicy{}, nil)
	return &CommandListener{l}
}
