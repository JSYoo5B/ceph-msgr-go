package daemoncore

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Connection captures the address and name used during this handshake.
type Connection struct {
	Local, Remote netip.AddrPort
	ServerID      uint64
}

// StatelessConfig describes a listener whose sessions do not resume.
// Authorize runs outside the lock with a slot reserved. Bind publishes
// under the lock and must never call consumer code.
type StatelessConfig[S comparable] struct {
	Listener                                 net.Listener
	Policy                                   messenger.AcceptPolicy
	ServerID                                 func() uint64
	MaxHandshakes, MaxPeers, MaxPendingPeers int
	LimitError                               error
	Authorize                                func(context.Context, messenger.AcceptedPeer, Connection) error
	Bind                                     func(*messenger.Transport, messenger.AcceptedPeer, Connection) (S, *messenger.Session)
}

// Stateless owns the socket, handshake reservations, FIFO and session workers.
type Stateless[S comparable] struct {
	config StatelessConfig[S]
	remove func()
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	changed   chan struct{}
	closed    bool
	failure   error
	admission AdmissionLog
	reserved  int // publication slots held by handshakes past authorization
	peers     map[S]*messenger.Session
	pending   []S
	accepted  uint64
}

func NewStateless[S comparable](config StatelessConfig[S]) *Stateless[S] {
	ctx, cancel := context.WithCancel(context.Background())
	return &Stateless[S]{config: config, ctx: ctx, cancel: cancel, changed: make(chan struct{}), peers: make(map[S]*messenger.Session)}
}

// Register makes daemon shutdown join all workers, including the accept loop.
func (l *Stateless[S]) Register(register func(func(), func(error), func() error) (func() bool, func())) error {
	publish, remove := register(l.start, l.shutdown, l.Close)
	if publish == nil {
		l.cancel()
		return errors.New("ceph: listener host returned no publish function")
	}
	l.remove = remove
	if !publish() {
		l.cancel()
		return messenger.ErrClosed
	}
	return nil
}

func (l *Stateless[S]) signal() { close(l.changed); l.changed = make(chan struct{}) } // mu held

func (l *Stateless[S]) start() {
	l.wg.Add(1)
	go l.serve()
}

// authorize reserves a publication slot, then asks the consumer's hook. A
// reservation held by a handshake is released when it ends.
func (l *Stateless[S]) authorize(ctx context.Context, peer messenger.AcceptedPeer, info Connection, reserved *bool) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return messenger.ErrClosed
	}
	if len(l.peers)+l.reserved >= l.config.MaxPeers || len(l.pending)+l.reserved >= l.config.MaxPendingPeers {
		l.mu.Unlock()
		return l.config.LimitError
	}
	l.reserved++
	*reserved = true
	l.mu.Unlock()
	return l.config.Authorize(ctx, peer, info)
}

func (l *Stateless[S]) record(r presence.ListenerRefusal) {
	l.admission.Record(r)
	l.signal()
}

func (l *Stateless[S]) serve() {
	l.admission.Serve(Loop{Listener: l.config.Listener, Max: l.config.MaxHandshakes, Mu: &l.mu, Workers: &l.wg, Closed: &l.closed, Failure: &l.failure, Signal: l.signal, Cancel: l.cancel, Handshake: l.handshake})
}

func (l *Stateless[S]) handshake(conn net.Conn) {
	defer l.wg.Done()
	info := Connection{Local: connect.Endpoint(conn.LocalAddr()), Remote: connect.Endpoint(conn.RemoteAddr())}
	accept := l.config.Policy
	if l.config.ServerID != nil {
		accept.ServerID = l.config.ServerID()
	}
	info.ServerID = accept.ServerID
	reserved := false
	accept.Authorize = func(ctx context.Context, peer messenger.AcceptedPeer) error {
		return l.authorize(ctx, peer, info, &reserved)
	}
	transport, peer, err := messenger.Accept(l.ctx, conn, accept)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.admission.Finish()
	if err = l.finishLocked(transport, peer, info, reserved, err); err != nil {
		l.record(AcceptRefusal(info.Remote, peer, err))
	}
}

// finishLocked ends one handshake (mu held): it releases the publication
// slot authorize reserved and publishes the session of an admitted peer,
// returning the handshake's cause when no session was published. The MDS
// messenger finishes its MGR command handshakes here too.
func (l *Stateless[S]) finishLocked(transport *messenger.Transport, peer messenger.AcceptedPeer, info Connection, reserved bool, err error) error {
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
	p, session := l.config.Bind(transport, peer, info)
	l.peers[p] = session
	l.pending = append(l.pending, p)
	l.accepted++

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
func (l *Stateless[S]) Accept(ctx context.Context) (S, error) {
	return PopPending(ctx, &l.mu, &l.pending, &l.changed, l.signal, l.terminalLocked)
}

func (l *Stateless[S]) terminalLocked() error {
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
func (l *Stateless[S]) WaitRefusal(ctx context.Context, after uint64) (presence.ListenerRefusal, error) {
	return l.admission.Wait(ctx, after, &l.mu, l.terminalLocked, &l.changed)
}

// Counts snapshots admission and publication under the listener lock.
func (l *Stateless[S]) Counts() presence.ListenerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.countsLocked()
}

func (l *Stateless[S]) countsLocked() presence.ListenerState {
	s := presence.ListenerState{
		Closed: l.closed, Err: l.failure,
		Handshakes: l.admission.Handshakes, Peers: len(l.peers), Pending: len(l.pending),
		Accepted: l.accepted, Refused: l.admission.Refused, Failed: l.admission.Failed, Recent: slices.Clone(l.admission.Recent),
	}

	if l.config.Listener != nil {
		s.Bound = l.config.Listener.Addr()
	}
	return s
}

// shutdown stops accepting and ends every handshake and session without
// waiting for them.
func (l *Stateless[S]) shutdown(cause error) {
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
	if l.config.Listener != nil {
		_ = l.config.Listener.Close()
	}
	for _, session := range peers {
		session.Fail(messenger.ErrClosed)
	}
}

// Close is idempotent: it closes the listener, every handshake and every
// published session, accepted or not, and waits for their workers and any
// Authorize call in progress.
func (l *Stateless[S]) Close() error {
	l.shutdown(messenger.ErrClosed)
	l.wg.Wait()
	if l.remove != nil {
		l.remove()
	}
	return nil
}
