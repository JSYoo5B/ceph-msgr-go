package messenger

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type linkState uint8

const (
	linkStandby linkState = iota
	linkConnecting
	linkReady
	linkClosed
)

// LinkIdentity describes a session generation. On acceptance the identity
// changes when CLIENT_IDENT claims the link, even if writing SERVER_IDENT
// fails and the peer has to resume that generation.
type LinkIdentity struct {
	// Generation numbers the link's sessions from 1.
	Generation uint64
	// Dialed reports that this side identified the session (CLIENT_IDENT);
	// Auth is then empty (the peer proved itself by its reply to this
	// side's authenticator). Otherwise Auth is what the acceptor's Verifier
	// authenticated.
	Dialed bool
	Auth   PeerAuth
	// PeerID is the peer's presented numeric name (CLIENT_IDENT or
	// SERVER_IDENT gid), not covered by authentication; Addresses its
	// presented address vector.
	PeerID        uint64
	Addresses     []ceph.Address
	PeerGlobalSeq uint64
	Features      uint64
	// Name is this endpoint's numeric name presented in the CLIENT_IDENT
	// or SERVER_IDENT that began this generation, and NameEpoch the epoch
	// of that name (LosslessConfig.NameOf, AcceptPolicy.ServerEpoch): a
	// name changed away and back has another epoch.
	Name, NameEpoch uint64
	// PeerRestarted reports, on the accepting side, that the CLIENT_IDENT
	// beginning this generation carried a client cookie different from the
	// session it replaced (a restarted peer instance).
	PeerRestarted bool
}

// LinkMessage is one inbound message with owned segments and the
// generation of the session it arrived in. Identity is that session's
// identity at receipt (its Addresses are shared with the link and must not
// be modified). Decoded is the value of LosslessConfig.DecodeSession,
// nil without it.
type LinkMessage struct {
	Generation uint64
	Identity   LinkIdentity
	Message    message.Message
	Decoded    any
}

// LinkState is a local view of a link without I/O.
type LinkState struct {
	Closed, Ready bool
	Err           error
	Identity      LinkIdentity
	// Resumes counts RECONNECT_OK resumptions, Resets session resets.
	Resumes, Resets uint64
	Queued, Unacked int
	// Compression is the current transport's onwire method. Each
	// connection negotiates its own, a resumption included.
	Compression   Compression
	ClientCookie  uint64
	ServerCookie  uint64
	ConnectSeq    uint64
	InSeq, OutSeq uint64
}

// Link is the lossless session with one peer. Its methods are safe for
// concurrent use.
type Link struct {
	reg  *Lossless
	key  ceph.Address
	done chan struct{}

	mu      sync.Mutex
	changed chan struct{}
	state   linkState
	attempt uint64
	// cancelDial ends the outgoing connection attempt in progress, its
	// backoff included; whatever supersedes the attempt calls it.
	cancelDial  context.CancelFunc
	replacing   bool
	established bool
	// restartPending: a CLIENT_IDENT showed that the peer restarted and no
	// session has been established since, so the next accepted one reports it
	// (LinkIdentity.PeerRestarted).
	restartPending bool
	// admitting is set while the first session of the link is still being
	// set up, by the Dial that created it (whose admission may still refuse
	// it) or by the accepted connection that created it. It is cleared in
	// the same critical section that installs that session or closes the
	// link, so a Dial waiting on it sees an admitted link or a closed one.
	admitting bool
	err       error
	identity  LinkIdentity

	clientCookie, serverCookie uint64
	connectSeq, peerGlobalSeq  uint64
	globalSeq                  uint64
	identName, identEpoch      uint64 // the name the last CLIENT_IDENT presented, and its epoch
	inSeq, outSeq              uint64
	resumes, resets            uint64

	queue, sent []*Outbound
	// reserved counts Sends admitted against MaxQueued that are still
	// copying their message outside mu.
	reserved    int
	queuedBytes uint64
	transport   *Transport
	stop        chan struct{}
	wake        chan struct{}
	ackDue      bool
	controls    []transport.Frame
	lastReceive time.Time

	pending connectResult

	inbound      []LinkMessage
	inboundBytes []int
	inboundTotal int
}

func (r *Lossless) newLinkLocked(addresses []ceph.Address) *Link {
	key := msgr2Of(addresses)
	l := &Link{reg: r, key: key, done: make(chan struct{}), changed: make(chan struct{}), wake: make(chan struct{}, 1), state: linkConnecting}
	l.identity.Addresses = slices.Clone(addresses)
	r.links[key] = l
	return l
}

func (l *Link) signal() { close(l.changed); l.changed = make(chan struct{}) } // mu held

func (l *Link) poke() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// beginSessionLocked starts a new session generation unless one is still
// being established.
func (l *Link) beginSessionLocked() {
	if l.established || l.identity.Generation == 0 {
		l.identity.Generation++
		l.established = false
	}
}

// dropTransportLocked ends the current transport or dial.
func (l *Link) dropTransportLocked() {
	l.attempt++
	if l.cancelDial != nil {
		l.cancelDial()
		l.cancelDial = nil
	}
	if l.transport != nil {
		_ = l.transport.Conn.Close()
		close(l.stop)
		l.transport, l.stop = nil, nil
	}
	l.controls, l.ackDue = nil, false
}

// requeueLocked is native requeue_sent.
func (l *Link) requeueLocked() {
	if len(l.sent) == 0 {
		return
	}
	l.outSeq -= uint64(len(l.sent))
	l.queue = append(slices.Clone(l.sent), l.queue...)
	l.sent = nil
}

// sentUpToLocked is the highest sequence this session has written: the
// requeued written messages lead the queue, numbered from outSeq on
// (mu held). A peer acknowledging more claims messages never sent.
func (l *Link) sentUpToLocked() uint64 {
	top := l.outSeq
	for _, o := range l.queue {
		if o.seq == 0 {
			break
		}
		top = max(top, o.seq)
	}
	return top
}

// discardRequeuedUpToLocked is native discard_requeued_up_to: requeued
// messages the peer received are acknowledged, and without requeued
// messages out_seq becomes seq.
func (l *Link) discardRequeuedUpToLocked(seq uint64) {
	if len(l.queue) == 0 || l.queue[0].seq == 0 {
		l.outSeq = seq
		return
	}
	count := l.outSeq
	for len(l.queue) > 0 && l.queue[0].seq != 0 && l.queue[0].seq <= seq {
		l.finishLocked(l.queue[0], SendAcknowledged, nil)
		l.queue[0] = nil
		l.queue = l.queue[1:]
		count++
	}
	l.outSeq = count
}

func (l *Link) ackLocked(seq uint64) {
	for len(l.sent) > 0 && l.sent[0].seq <= seq {
		l.finishLocked(l.sent[0], SendAcknowledged, nil)
		l.sent[0] = nil
		l.sent = l.sent[1:]
	}
}

// discardLocked finishes every queued and written message: never written
// ones as not sent, written ones as uncertain.
func (l *Link) discardLocked(cause error) {
	for _, o := range l.sent {
		l.finishLocked(o, SendUncertain, cause)
	}
	for _, o := range l.queue {
		if o.written {
			l.finishLocked(o, SendUncertain, cause)
		} else {
			l.finishLocked(o, SendNotSent, cause)
		}
	}
	l.sent, l.queue = nil, nil
}

// resetSessionLocked is native reset_session.
func (l *Link) resetSessionLocked(cause error) {
	l.discardLocked(cause)
	l.outSeq, l.inSeq = 0, 0
	l.clientCookie, l.serverCookie, l.connectSeq, l.peerGlobalSeq = 0, 0, 0, 0
	l.resets++
}

func (l *Link) closeLocked(cause error) {
	if cause == nil {
		cause = ErrClosed
	}
	if l.state == linkClosed {
		return
	}
	l.dropTransportLocked()
	l.state, l.err, l.replacing, l.admitting = linkClosed, cause, false, false
	l.discardLocked(cause)
	close(l.done)
	l.signal()
}

// installLocked publishes t as the link's transport. It is the one place a
// session becomes established, by either side and by identification or
// resumption: what was pending until then ends here.
func (l *Link) installLocked(t *Transport) {
	l.attempt++
	l.cancelDial = nil
	l.established, l.admitting, l.restartPending = true, false, false
	l.transport, l.stop = t, make(chan struct{})
	l.state, l.replacing = linkReady, false
	l.lastReceive = time.Now()
	l.ackDue = l.inSeq > 0
	attempt, stop := l.attempt, l.stop
	t.reader.Buffer()
	l.reg.wg.Add(2)
	go l.readLoop(t, attempt)
	go l.writeLoop(t, attempt, stop)
	l.poke()
	l.signal()
}

// fault ends the transport of attempt and continues as native _fault does.
func (l *Link) fault(attempt uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.faultLocked(attempt)
}

// faultLocked is fault with mu held.
func (l *Link) faultLocked(attempt uint64) {
	if l.attempt != attempt || l.state == linkClosed {
		return
	}
	fromReady := l.state == linkReady
	l.dropTransportLocked()
	l.requeueLocked()
	if len(l.queue) == 0 || l.reg.config.Policy.server() {
		// Native policy.server goes to standby even with messages queued.
		l.state = linkStandby
		l.signal()
		return
	}
	if fromReady || l.serverCookie != 0 {
		l.connectSeq++
	}
	l.startDialLocked()
}

// Next returns the oldest undelivered inbound message. Accepted messages
// drain before the terminal cause. ctx bounds only this wait; a canceled
// wait consumes nothing.
func (l *Link) Next(ctx context.Context) (LinkMessage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return LinkMessage{}, err
		}
		done := ctx.Done()
		l.mu.Lock()
		select {
		case <-done:
			l.mu.Unlock()
			return LinkMessage{}, ctx.Err()
		default:
		}
		if len(l.inbound) > 0 {
			m := l.inbound[0]
			l.inbound[0] = LinkMessage{}
			l.inbound = l.inbound[1:]
			l.inboundTotal -= l.inboundBytes[0]
			l.inboundBytes = l.inboundBytes[1:]
			l.mu.Unlock()
			return m, nil
		}
		err, changed := l.err, l.changed
		l.mu.Unlock()
		if err != nil {
			return LinkMessage{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return LinkMessage{}, ctx.Err()
		}
	}
}

// Send queues m for the session of generation. It is refused, with an
// error wrapping ErrNotSent and nothing queued, when ctx has ended, its
// frame (the 41-byte header segment and every payload) exceeds
// MessageLimit (also wire.ErrLimit), the link is closed, generation is not
// current or either queue limit would be exceeded. ctx bounds only that decision: a queued
// message is never withdrawn.
func (l *Link) Send(ctx context.Context, generation uint64, m message.Message) (*Outbound, error) {
	if err := ctx.Err(); err != nil {
		return nil, notSent(err)
	}
	size := m.FrameSize()
	if size > uint64(l.reg.config.MessageLimit) {
		return nil, notSent(fmt.Errorf("%w: message frame larger than the frame limit", wire.ErrLimit))
	}
	// Admit before copying: a refused Send copies nothing. The slot stays
	// reserved while the message is copied outside the lock.
	l.mu.Lock()
	if err := l.admitSendLocked(generation, size); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	l.reserved++
	l.queuedBytes += size
	l.mu.Unlock()
	o := &Outbound{charge: size, generation: generation, done: make(chan struct{})}
	o.message = message.Message{
		Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data),
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reserved--
	if err := l.admitSendLocked(generation, 0); err != nil {
		l.queuedBytes -= size
		return nil, err
	}
	l.queue = append(l.queue, o)
	if l.state == linkStandby && !l.reg.config.Policy.server() {
		if l.serverCookie != 0 {
			l.connectSeq++
		}
		l.startDialLocked()
	}
	l.poke()
	return o, nil
}

// controlLocked queues a keepalive control frame (mu held). A frame of the
// same tag still unwritten is replaced: only the latest timestamp matters,
// so the controls a peer can make the link hold stay bounded (one of each
// tag) while the writer is stalled.
func (l *Link) controlLocked(f transport.Frame) {
	for i := range l.controls {
		if l.controls[i].Tag == f.Tag {
			l.controls[i] = f
			return
		}
	}
	l.controls = append(l.controls, f)
}

// admitSendLocked decides whether a Send of generation may be queued: the
// link is open, generation is current and the queued, unacknowledged and
// reserved messages leave room under both limits (mu held).
func (l *Link) admitSendLocked(generation, size uint64) error {
	switch {
	case l.state == linkClosed:
		return notSent(l.err)
	case generation != l.identity.Generation:
		return notSent(ErrStaleGeneration)
	case l.reg.config.MaxQueuedBytes != 0 && size > l.reg.config.MaxQueuedBytes-l.queuedBytes:
		return notSent(fmt.Errorf("%w: lossless send byte bound", wire.ErrLimit))
	case len(l.queue)+len(l.sent)+l.reserved >= l.reg.config.MaxQueued:
		return notSent(fmt.Errorf("%w: lossless send queue bound", wire.ErrLimit))
	}
	return nil
}

// Identity returns the current session's identity; its slices are copies.
func (l *Link) Identity() LinkIdentity {
	l.mu.Lock()
	defer l.mu.Unlock()
	id := l.identity
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

// State returns a local snapshot.
func (l *Link) State() LinkState {
	l.mu.Lock()
	defer l.mu.Unlock()
	id, method := l.identity, CompressionNone
	id.Addresses = slices.Clone(id.Addresses)
	if l.transport != nil {
		method = l.transport.Compression
	}
	return LinkState{
		Closed: l.state == linkClosed, Ready: l.state == linkReady, Err: l.err, Identity: id, Compression: method,
		Resumes: l.resumes, Resets: l.resets, Queued: len(l.queue), Unacked: len(l.sent),
		ClientCookie: l.clientCookie, ServerCookie: l.serverCookie, ConnectSeq: l.connectSeq,
		InSeq: l.inSeq, OutSeq: l.outSeq,
	}
}

// Done is closed when the link has closed; Err is then its cause.
func (l *Link) Done() <-chan struct{} { return l.done }

// Err is the link's terminal cause, nil while it is open.
func (l *Link) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

// Changed is closed at the link's next state change.
func (l *Link) Changed() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.changed
}

// Break closes the current transport as a transport fault would, leaving
// the session to resume (a forced transport break).
func (l *Link) Break() {
	l.mu.Lock()
	attempt, ready := l.attempt, l.state == linkReady
	if ready {
		_ = l.transport.Conn.Close()
	}
	l.mu.Unlock()
	if ready {
		l.fault(attempt)
	}
}

// Close is idempotent: it ends the link with ErrClosed, finishing its
// messages as Close of a session reset would.
func (l *Link) Close() { l.CloseWith(ErrClosed) }

// CloseWith ends the link as Close does, with cause, unless it has
// already closed. A nil cause means ErrClosed.
func (l *Link) CloseWith(cause error) {
	l.mu.Lock()
	l.closeLocked(cause)
	l.mu.Unlock()
	l.reg.remove(l)
}
