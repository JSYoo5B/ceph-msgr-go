package daemoncore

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
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Listener accepts OSD and client sessions for one daemon. The MDS
// messenger (mds.Daemon.Serve) holds one without a socket of its own for its
// MGR command peers (CommandListener). Its methods are safe for concurrent
// use.
type Listener struct {
	// remove unregisters the listener from its daemon (ListenerHost.Acceptor).
	remove   func()
	options  presence.ListenerOptions
	listener net.Listener
	policy   messenger.AcceptPolicy
	// serverID is the SERVER_IDENT numeric name of the next handshake: the
	// MGR's global ID.
	serverID func() uint64
	// commandsOnly is the MDS messenger's: only MCommand is decoded.
	commandsOnly bool
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup

	mu        sync.Mutex
	changed   chan struct{}
	closed    bool
	failure   error
	admission AdmissionLog
	reserved  int // publication slots held by handshakes past authorization
	peers     map[*presence.Peer]*messenger.Session
	pending   []*presence.Peer
	accepted  uint64
	last      presence.PeerIdentity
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

func (l *Listener) signal() { close(l.changed); l.changed = make(chan struct{}) } // mu held

func (l *Listener) start() {
	l.wg.Add(1)
	go l.serve()
}

// errPeerLimit refuses a peer beyond MaxPeers or MaxPendingPeers
// before SERVER_IDENT, so a refused peer never believes it was admitted.
var errPeerLimit = errors.New("ceph: peer or pending-session limit reached")

// authorize reserves a publication slot, then asks the consumer's hook. A
// reservation held by a handshake is released when it ends.
func (l *Listener) authorize(ctx context.Context, peer messenger.AcceptedPeer, serverID uint64, reserved *bool) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return messenger.ErrClosed
	}
	if len(l.peers)+l.reserved >= l.options.MaxPeers || len(l.pending)+l.reserved >= l.options.MaxPendingPeers {
		l.mu.Unlock()
		return errPeerLimit
	}
	l.reserved++
	*reserved = true
	l.mu.Unlock()
	if l.options.Authorize == nil {
		return presence.ErrPeerDenied
	}
	identity := l.identity(peer, serverID, netip.AddrPort{})
	identity.Generation = 0
	if err := l.options.Authorize(ctx, identity); err != nil {
		return fmt.Errorf("%w: %w", presence.ErrPeerDenied, err)
	}
	return nil
}

func (l *Listener) identity(peer messenger.AcceptedPeer, serverID uint64, remote netip.AddrPort) presence.PeerIdentity {
	t := policy.PeerTicket(peer.Auth)
	return presence.PeerIdentity{
		Generation: peer.ServerGlobalSeq, Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID,
		SecretID: t.SecretID, TicketExpires: t.Expires, Caps: presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps},
		MgrGlobalID: serverID, Addresses: daemon.DetachedAddresses(peer.Addresses), Target: peer.Target,
		PeerID: peer.PeerID, PeerGlobalSeq: peer.PeerGlobalSeq, PeerSupported: peer.PeerSupported,
		PeerRequired: peer.PeerRequired, PeerFlags: peer.PeerFlags, PeerCookie: peer.PeerCookie,
		Features: peer.Features, ConnectionMode: connect.Mode(l.options.ConnectionMode), Remote: remote,
	}
}

func (l *Listener) record(r presence.ListenerRefusal) {
	l.admission.Record(r)
	l.signal()
}

func (l *Listener) serve() {
	l.admission.Serve(Loop{Listener: l.listener, Max: l.options.MaxHandshakes, Mu: &l.mu, Workers: &l.wg, Closed: &l.closed, Failure: &l.failure, Signal: l.signal, Cancel: l.cancel, Handshake: l.handshake})
}

func (l *Listener) handshake(conn net.Conn) {
	defer l.wg.Done()
	remote := RemoteOf(conn)
	policy := l.policy
	policy.ServerID = l.serverID()
	reserved := false
	policy.Authorize = func(ctx context.Context, peer messenger.AcceptedPeer) error {
		return l.authorize(ctx, peer, policy.ServerID, &reserved)
	}
	transport, peer, err := messenger.Accept(l.ctx, conn, policy, l.options.HandshakeTimeout)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.admission.Finish()
	if err = l.finishLocked(transport, peer, policy.ServerID, remote, reserved, err); err != nil {
		l.record(AcceptRefusal(remote, peer, err))
	}
}

// finishLocked ends one handshake (mu held): it releases the publication
// slot authorize reserved and publishes the session of an admitted peer,
// returning the handshake's cause when no session was published. The MDS
// messenger finishes its MGR command handshakes here too.
func (l *Listener) finishLocked(transport *messenger.Transport, peer messenger.AcceptedPeer, serverID uint64, remote netip.AddrPort, reserved bool, err error) error {
	if reserved {
		l.reserved--
	}
	if err == nil && l.closed {
		_ = transport.Conn.Close()
		err = &messenger.AcceptError{Stage: "admission", Err: messenger.ErrClosed}
	}
	if err != nil {
		return err
	}
	id := l.identity(peer, serverID, remote)
	config := messenger.Config{WriteTimeout: l.options.HandshakeTimeout, KeepaliveInterval: l.options.KeepaliveInterval, KeepaliveTimeout: l.options.KeepaliveTimeout}
	p, session := daemon.BindPeer[presence.ListenerOptions, presence.PeerIdentity, presence.Peer](l.options, id, l.commandsOnly, transport, config)
	l.peers[p] = session
	l.pending = append(l.pending, p)
	l.accepted++
	l.last = id
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		<-session.Done()
		session.Wait()
		l.mu.Lock()
		delete(l.peers, p)
		l.signal()
		l.mu.Unlock()
	}()
	session.Start()
	l.signal()
	return nil
}

// Accept returns the next published peer session in publication order.
// ctx bounds only this wait; a canceled wait consumes nothing, also with a
// peer queued. Cancellation is decided under the listener lock immediately
// before the dequeue, so a peer published after ctx ends, even one
// published while this call waits for the lock, stays queued. Under the
// lock only ctx's Done channel is received from, without blocking; no
// method of ctx runs while the lock is held. After Close or a listener
// failure it returns the terminal cause once no published peer is waiting.
func (l *Listener) Accept(ctx context.Context) (*presence.Peer, error) {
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

// WaitRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, waiting for one under ctx, which bounds only this
// wait. Only the latest 32 records are kept.
func (l *Listener) WaitRefusal(ctx context.Context, after uint64) (presence.ListenerRefusal, error) {
	return l.admission.Wait(ctx, after, &l.mu, l.terminalLocked, &l.changed)
}

// State returns a local snapshot.
func (l *Listener) State() presence.ListenerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := presence.ListenerState{
		Closed: l.closed, Err: l.failure, Advertised: slices.Clone(l.options.Addresses),
		Handshakes: l.admission.Handshakes, Peers: len(l.peers), Pending: len(l.pending),
		Accepted: l.accepted, Refused: l.admission.Refused, Failed: l.admission.Failed, Recent: slices.Clone(l.admission.Recent), LastAccepted: l.last,
	}
	s.LastAccepted.Addresses = slices.Clone(l.last.Addresses)
	if l.listener != nil {
		s.Bound = l.listener.Addr()
	}
	return s
}

// shutdown stops accepting and ends every handshake and session without
// waiting for them.
func (l *Listener) shutdown(cause error) {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		if l.failure == nil && cause != nil && !errors.Is(cause, messenger.ErrClosed) {
			l.failure = cause
		}
	}
	peers := make([]*messenger.Session, 0, len(l.peers))
	for _, p := range l.peers {
		peers = append(peers, p)
	}
	l.signal()
	l.mu.Unlock()
	l.cancel()
	if l.listener != nil {
		_ = l.listener.Close()
	}
	for _, session := range peers {
		session.Fail(messenger.ErrClosed)
	}
}

// Close is idempotent: it closes the listener, every handshake and every
// published session, accepted or not, and waits for their workers and any
// Authorize call in progress.
func (l *Listener) Close() error {
	l.shutdown(messenger.ErrClosed)
	l.wg.Wait()
	if l.remove != nil {
		l.remove()
	}
	return nil
}

// CommandListener is a Listener without a socket of its own, on which
// only MCommand is decoded: a role that runs its own handshakes (the MDS
// messenger) hands it each MGR command peer. Its methods are safe for
// concurrent use.
type CommandListener struct{ l *Listener }

// Authorize reserves a publication slot for an authenticated command peer
// presented as serverID, then asks the Authorize hook; *reserved reports
// the reservation, which Finish releases.
func (c *CommandListener) Authorize(ctx context.Context, peer messenger.AcceptedPeer, serverID uint64, reserved *bool) error {
	return c.l.authorize(ctx, peer, serverID, reserved)
}

// Finish ends one command handshake: it releases the reservation and
// publishes the session of an admitted peer, returning the handshake's
// cause when no session was published.
func (c *CommandListener) Finish(transport *messenger.Transport, peer messenger.AcceptedPeer, serverID uint64, remote netip.AddrPort, reserved bool, err error) error {
	c.l.mu.Lock()
	defer c.l.mu.Unlock()
	return c.l.finishLocked(transport, peer, serverID, remote, reserved, err)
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

// decode fills the decoded field of in for a MGR daemon message type.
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
		if a.Type != 2 || !a.Endpoint.IsValid() {
			return fail(errors.New("ceph: every advertised MGR address must be a msgr2 address with an endpoint"))
		}
	}
	options.Addresses = slices.Clone(options.Addresses)
	if err := (Bounds{Handshakes: &options.MaxHandshakes, Peers: &options.MaxPeers, Pending: &options.MaxPendingPeers, Buffered: &options.MaxBufferedMessages}).Resolve(); err != nil {
		return fail(err)
	}
	if options.HandshakeTimeout == 0 {
		options.HandshakeTimeout = 10 * time.Second
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = host.KeepaliveInterval
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = host.KeepaliveTimeout
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = host.MaxFrameSize
	}
	if options.HandshakeTimeout < 0 || options.KeepaliveInterval <= 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return fail(errors.New("ceph: invalid MGR listener timeouts"))
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return fail(errors.New("ceph: frame limit must be between 1 KiB and 1 GiB"))
	}
	if options.MaxBufferedBytes == 0 {
		options.MaxBufferedBytes = int(options.MaxFrameSize)
	}
	if options.MaxBufferedBytes < 1024 || options.MaxBufferedBytes > 1<<30 {
		return fail(errors.New("ceph: MaxBufferedBytes must be between 1 KiB and 1 GiB"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &Listener{options: options, listener: options.Listener, ctx: ctx, cancel: cancel, changed: make(chan struct{}), peers: make(map[*presence.Peer]*messenger.Session),
		serverID: role.ServerID}
	l.policy = messenger.AcceptPolicy{
		Self: role.Self, Addresses: slices.Clone(options.Addresses),
		Peers:    role.Peers,
		Mode:     mode,
		Verifier: host.Verifier, CheckIdentity: policy.CheckIdentity(false),
		HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		GlobalSeq: host.GlobalSeq,
	}
	publish, remove := host.Acceptor(l.start, l.shutdown, l.Close)
	if publish == nil {
		cancel()
		return fail(errors.New("ceph: MGR listener host's Acceptor returned no publish function"))
	}
	l.remove = remove
	if !publish() {
		cancel()
		return fail(messenger.ErrClosed)
	}
	return l, nil
}

// NewCommandListener returns a command listener whose sessions end with
// ctx. It is not registered with a daemon: its owner shuts it down and
// joins it.
func NewCommandListener(ctx context.Context, options presence.ListenerOptions) *CommandListener {
	return &CommandListener{&Listener{ctx: ctx, cancel: func() {}, changed: make(chan struct{}), peers: make(map[*presence.Peer]*messenger.Session), commandsOnly: true, options: options}}
}
