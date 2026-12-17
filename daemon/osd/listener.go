package osd

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The accept loop shared by the OSD role's listeners (the heartbeat
// listener and the public and cluster listener). Each listener verifies a
// peer's CephX OSD service authorizer against the daemon's rotating OSD
// service secrets by exact secret ID, as a stock OSD's MonClient does for
// ms_public, ms_cluster and both hb servers
// (ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc handle_auth_request), and
// publishes a session only after CLIENT_IDENT and SERVER_IDENT were
// exchanged and the consumer's Authorize admitted the identified peer.
// Every connection that is not published leaves a refusal or failure
// record without key or ticket material.

// ErrPeerDenied is the cause recorded for a peer the Authorize hook of
// an OSD-role listener refused, or every peer when no hook is set.
var ErrPeerDenied = errors.New("ceph: OSD role peer not authorized")

// ListenerRefusal records one connection an OSD-role listener did not
// publish: Refused for a deliberate refusal of the listener (a refusal
// frame, an identity, feature or authorization check), otherwise a
// transport failure, timeout or malformed peer input. Entity is the
// verified ticket's entity, when the handshake got that far. No key or
// ticket bytes are kept.
type ListenerRefusal struct {
	Sequence uint64
	Time     time.Time
	Remote   netip.AddrPort
	Stage    string
	Refused  bool
	Reason   string
	Entity   string
	Err      error
}

// osdListenerLimits are the bounds and timeouts every OSD-role listener
// takes, with presence.ListenerOptions' meanings.
type osdListenerLimits struct {
	MaxHandshakes, MaxPeers, MaxPendingPeers int
	HandshakeTimeout                         time.Duration
	KeepaliveInterval, KeepaliveTimeout      time.Duration
	MaxFrameSize                             uint32
}

// resolve applies the defaults and checks the bounds; what names the
// listener in errors.
func (l *osdListenerLimits) resolve(d *daemoncore.Daemon, what string) error {
	options := d.Options()
	for _, field := range []struct {
		value      *int
		def, limit int
		name       string
	}{{&l.MaxHandshakes, 16, 1024, "MaxHandshakes"}, {&l.MaxPeers, 256, 65536, "MaxPeers"}} {
		if *field.value == 0 {
			*field.value = field.def
		}
		if *field.value < 1 || *field.value > field.limit {
			return fmt.Errorf("ceph: %s must be between 1 and %d", field.name, field.limit)
		}
	}
	if l.MaxPendingPeers == 0 {
		l.MaxPendingPeers = min(16, l.MaxPeers)
	}
	if l.MaxPendingPeers < 1 || l.MaxPendingPeers > l.MaxPeers {
		return errors.New("ceph: MaxPendingPeers must be between 1 and MaxPeers")
	}
	if l.HandshakeTimeout == 0 {
		l.HandshakeTimeout = 10 * time.Second
	}
	if l.KeepaliveInterval == 0 {
		l.KeepaliveInterval = options.KeepaliveInterval
	}
	if l.KeepaliveTimeout == 0 {
		l.KeepaliveTimeout = options.KeepaliveTimeout
	}
	if l.MaxFrameSize == 0 {
		l.MaxFrameSize = options.MaxFrameSize
	}
	if l.HandshakeTimeout < 0 || l.KeepaliveInterval <= 0 || l.KeepaliveTimeout <= l.KeepaliveInterval {
		return fmt.Errorf("ceph: invalid %s listener timeouts", what)
	}
	if l.MaxFrameSize < 1024 || l.MaxFrameSize > 1<<30 {
		return errors.New("ceph: frame limit must be between 1 KiB and 1 GiB")
	}
	return nil
}

// osdAccepted is a published session of an OSD-role listener.
type osdAccepted interface {
	comparable
	osdPeerOf() *osdPeer
}

// osdAcceptor is one OSD-role listener's accept loop, publication queue
// and refusal records. S is its session type and I the identity its
// Authorize hook sees.
type osdAcceptor[S osdAccepted, I any] struct {
	daemon   *Daemon
	limits   osdListenerLimits
	listener net.Listener
	policy   messenger.AcceptPolicy
	what     string
	// identify builds the identity of an identified peer; admit checks it
	// before the consumer's hook; authorize is that hook; publish wraps
	// the started peer session; public decodes client operation traffic.
	identify  func(peer messenger.AcceptedPeer, local, remote netip.AddrPort) I
	admit     func(messenger.AcceptedPeer) error
	authorize func(context.Context, I) error
	publish   func(*osdPeer, I) S
	public    bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// acceptor registers the listener with its daemon.
	acceptor daemoncore.Acceptor

	mu         sync.Mutex
	changed    chan struct{}
	closed     bool
	failure    error
	handshakes int
	reserved   int
	peers      map[S]struct{}
	pending    []S
	accepted   uint64
	refused    uint64
	failed     uint64
	recent     []ListenerRefusal
}

func (a *osdAcceptor[S, I]) init() {
	a.ctx, a.cancel = context.WithCancel(context.Background())
	a.changed = make(chan struct{})
	a.peers = make(map[S]struct{})
}

func (a *osdAcceptor[S, I]) signal() { close(a.changed); a.changed = make(chan struct{}) } // mu held

func (a *osdAcceptor[S, I]) start() {
	a.wg.Add(1)
	go a.serve()
}

func (a *osdAcceptor[S, I]) authorizePeer(ctx context.Context, peer messenger.AcceptedPeer, local, remote netip.AddrPort, reserved *bool) error {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return messenger.ErrClosed
	}
	if len(a.peers)+a.reserved >= a.limits.MaxPeers || len(a.pending)+a.reserved >= a.limits.MaxPendingPeers {
		a.mu.Unlock()
		return fmt.Errorf("ceph: %s peer or pending-session limit reached", a.what)
	}
	a.reserved++
	*reserved = true
	a.mu.Unlock()
	if a.admit != nil {
		if err := a.admit(peer); err != nil {
			return err
		}
	}
	if a.authorize == nil {
		return ErrPeerDenied
	}
	if err := a.authorize(ctx, a.identify(peer, local, remote)); err != nil {
		return fmt.Errorf("%w: %w", ErrPeerDenied, err)
	}
	return nil
}

func (a *osdAcceptor[S, I]) record(r ListenerRefusal) { // mu held
	if r.Refused {
		a.refused++
	} else {
		a.failed++
	}
	r.Sequence = a.refused + a.failed
	a.recent = append(a.recent, r)
	if len(a.recent) > presence.MaxRecentRefusals {
		a.recent = slices.Delete(a.recent, 0, len(a.recent)-presence.MaxRecentRefusals)
	}
	a.signal()
}

func (a *osdAcceptor[S, I]) serve() {
	defer a.wg.Done()
	for {
		conn, err := a.listener.Accept()
		if err != nil {
			a.mu.Lock()
			if !a.closed && a.failure == nil {
				a.failure = err
			}
			a.signal()
			a.mu.Unlock()
			a.cancel()
			return
		}
		a.mu.Lock()
		if a.closed {
			a.mu.Unlock()
			_ = conn.Close()
			return
		}
		if a.handshakes >= a.limits.MaxHandshakes {
			a.record(ListenerRefusal{Time: time.Now(), Remote: presence.RemoteOf(conn), Stage: "admission", Refused: true, Reason: "too many concurrent handshakes"})
			a.mu.Unlock()
			_ = conn.Close()
			continue
		}
		a.handshakes++
		a.wg.Add(1)
		a.mu.Unlock()
		go a.handshake(conn)
	}
}

func (a *osdAcceptor[S, I]) handshake(conn net.Conn) {
	defer a.wg.Done()
	remote, local := presence.RemoteOf(conn), endpointOf(conn.LocalAddr())
	accept := a.policy
	reserved := false
	accept.Authorize = func(ctx context.Context, peer messenger.AcceptedPeer) error {
		return a.authorizePeer(ctx, peer, local, remote, &reserved)
	}
	accept.Timeout = a.limits.HandshakeTimeout
	transport, peer, err := messenger.Accept(a.ctx, conn, accept)
	a.mu.Lock()
	a.handshakes--
	if reserved {
		a.reserved--
	}
	if err == nil && a.closed {
		_ = transport.Conn.Close()
		err = &messenger.AcceptError{Stage: "admission", Err: messenger.ErrClosed}
	}
	if err != nil {
		refusal := ListenerRefusal{Time: time.Now(), Remote: remote, Reason: err.Error(), Err: err}
		var accept *messenger.AcceptError
		if errors.As(err, &accept) {
			refusal.Stage, refusal.Refused, refusal.Reason = string(accept.Stage), accept.Refused, accept.Err.Error()
		}
		if policy.PeerTicket(peer.Auth).EntityID != "" {
			refusal.Entity = ceph.EntityName{Type: policy.PeerTicket(peer.Auth).EntityType, ID: policy.PeerTicket(peer.Auth).EntityID}.String()
		}
		a.record(refusal)
		a.mu.Unlock()
		return
	}
	p := &osdPeer{daemon: a.daemon, inbound: daemon.NewQueue[ControlMessage](a.daemon.role.maxInboundBytes), peer: peer.PeerType, generation: peer.ServerGlobalSeq, features: peer.Features, limit: a.limits.MaxFrameSize, public: a.public, peerID: peer.PeerID}
	config := messenger.Config{WriteTimeout: a.limits.HandshakeTimeout, KeepaliveInterval: a.limits.KeepaliveInterval, KeepaliveTimeout: a.limits.KeepaliveTimeout}
	config.OnMessage = p.receive
	config.OnClose = func(error) {}
	p.session = messenger.New(transport, config)
	s := a.publish(p, a.identify(peer, local, remote))
	a.peers[s] = struct{}{}
	a.pending = append(a.pending, s)
	a.accepted++
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		<-p.session.Done()
		p.session.Wait()
		a.mu.Lock()
		delete(a.peers, s)
		a.signal()
		a.mu.Unlock()
	}()
	p.session.Start()
	a.signal()
	a.mu.Unlock()
}

// accept returns the next published session in publication order.
func (a *osdAcceptor[S, I]) accept(ctx context.Context) (S, error) {
	var none S
	for {
		if err := ctx.Err(); err != nil {
			return none, err
		}
		done := ctx.Done()
		a.mu.Lock()
		if daemon.Signaled(done) {
			a.mu.Unlock()
			return none, ctx.Err()
		}
		if len(a.pending) > 0 {
			s := a.pending[0]
			a.pending = a.pending[1:]
			a.signal()
			a.mu.Unlock()
			return s, nil
		}
		err, changed := a.terminalLocked(), a.changed
		a.mu.Unlock()
		if err != nil {
			return none, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return none, ctx.Err()
		}
	}
}

func (a *osdAcceptor[S, I]) terminalLocked() error {
	if a.failure != nil {
		return a.failure
	}
	if a.closed {
		return messenger.ErrClosed
	}
	return nil
}

func (a *osdAcceptor[S, I]) nextRefusal(ctx context.Context, after uint64) (ListenerRefusal, error) {
	for {
		a.mu.Lock()
		for _, r := range a.recent {
			if r.Sequence > after {
				a.mu.Unlock()
				return r, nil
			}
		}
		err, changed := a.terminalLocked(), a.changed
		a.mu.Unlock()
		if err != nil {
			return ListenerRefusal{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ListenerRefusal{}, ctx.Err()
		}
	}
}

// osdAcceptorCounts is the shared part of a listener's State.
type osdAcceptorCounts struct {
	Closed                     bool
	Err                        error
	Bound                      net.Addr
	Handshakes, Peers, Pending int
	Accepted, Refused, Failed  uint64
	Recent                     []ListenerRefusal
}

func (a *osdAcceptor[S, I]) counts() osdAcceptorCounts {
	a.mu.Lock()
	defer a.mu.Unlock()
	return osdAcceptorCounts{
		Closed: a.closed, Err: a.failure, Bound: a.listener.Addr(), Handshakes: a.handshakes, Peers: len(a.peers),
		Pending: len(a.pending), Accepted: a.accepted, Refused: a.refused, Failed: a.failed, Recent: slices.Clone(a.recent),
	}
}

func (a *osdAcceptor[S, I]) shutdown(cause error) {
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		if a.failure == nil && cause != nil && !errors.Is(cause, messenger.ErrClosed) {
			a.failure = cause
		}
	}
	peers := make([]S, 0, len(a.peers))
	for s := range a.peers {
		peers = append(peers, s)
	}
	a.signal()
	a.mu.Unlock()
	a.cancel()
	_ = a.listener.Close()
	for _, s := range peers {
		s.osdPeerOf().session.Fail(messenger.ErrClosed)
	}
}

// close ends the listener, every handshake and every published session,
// accepted or not, joins their workers and unregisters the listener.
func (a *osdAcceptor[S, I]) close() error {
	a.shutdown(messenger.ErrClosed)
	a.wg.Wait()
	a.daemon.core.Remove(&a.acceptor)
	return nil
}
