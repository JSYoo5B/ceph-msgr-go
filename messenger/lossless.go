package messenger

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"slices"
	"sync"

	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Lossless msgr2.1 sessions between peers that may both connect (protocol
// stage 3: MON to MON, OSD to OSD and MDS to MDS), and the server side of
// sessions only the peer connects (an MDS's CLIENT sessions). Native
// policies, from ceph/ceph/blob/v20.2.4/src/msg/Policy.h:
// lossless_peer_reuse (not lossy, not server, standby, resetcheck), given by
// ceph/ceph/blob/v20.2.4/src/ceph_mon.cc to MON peers; lossless_peer (the
// same without resetcheck, PeerNoReset), given by
// ceph/ceph/blob/v20.2.4/src/ceph_osd.cc to OSD peers on the cluster
// messenger and by ceph/ceph/blob/v20.2.4/src/ceph_mds.cc to MDS peers; and
// stateful_server (not lossy, server, standby, resetcheck,
// LosslessConfig.StatefulServer), given by ceph_mds.cc to CLIENT peers.
// The Go implementation is independent.
// Session behaviour was determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc:
// _fault, requeue_sent, discard_requeued_up_to, reset_session,
// send_client_ident, send_reconnect, handle_session_reset,
// handle_session_retry, handle_session_retry_global, handle_wait,
// handle_reconnect_ok, handle_server_ident, handle_reconnect,
// handle_existing_connection, reuse_connection, send_server_ident and
// send_reconnect_ok.
//
// A Link is the session with one peer, found by the peer's msgr2 address
// (Decision: native looks connections up by the whole address vector; a
// MON's vector is fixed by its MonMap entry and its msgr2 entry names it).
// It outlives its transports. Session state, as native keeps it per
// connection: the client cookie (the connecting side's), the server cookie
// (the accepting side's, zero until SERVER_IDENT), the connect sequence, the
// peer's global sequence, the last received message sequence (in_seq) and
// the last sequence written (out_seq), the out queue and the written but
// unacknowledged messages (sent).
//
// Continuations, as native:
//
//   - A transport fault requeues the written, unacknowledged messages in
//     front of the queue with out_seq lowered by their count, so they are
//     written again with their sequences. With nothing queued the link goes
//     to standby and dials only when a message is queued; otherwise it dials
//     at once (connect_seq incremented from READY, or from a failed attempt
//     only when a server cookie exists), backing off from 0.2 s to 15 s
//     (ms_initial_backoff, ms_max_backoff), WAIT jumping to the maximum.
//   - The connecting side sends SESSION_RECONNECT when it holds a server
//     cookie and CLIENT_IDENT (generating a client cookie when it has none)
//     otherwise. It answers RETRY with connect_seq = peer's + 1,
//     RETRY_GLOBAL with a global sequence above the peer's, a full
//     SESSION_RESET by resetting the session (below) and a partial one by
//     clearing only the server cookie, connect_seq and in_seq, each with a
//     new frame on the same connection; WAIT and a failure back off and
//     dial again. RECONNECT_OK drops the requeued messages it acknowledges
//     and resumes; SERVER_IDENT establishes a session (flags 0 and a nonzero
//     server cookie are required: a lossy answer is refused).
//   - The accepting side decides SESSION_RECONNECT: full reset without a
//     live session, a reset when the client cookie differs (full with
//     resetcheck, partial without), partial reset when its own server
//     cookie is zero, RETRY_GLOBAL while replacing
//     or for a stale global sequence, RETRY for a stale connect sequence,
//     WAIT on an equal connect sequence when the peer's msgr2 address is
//     greater than this endpoint's, and otherwise RECONNECT_OK with in_seq,
//     dropping the requeued messages up to the peer's in_seq. It decides
//     CLIENT_IDENT: WAIT while replacing, a stale global sequence closed
//     without a frame (unless the peer clearly restarted: a different
//     client cookie while the session is neither ready nor in standby,
//     which resets the session under either policy), a restarted peer (a
//     different client cookie) resets the session with resetcheck and
//     otherwise keeps its queued and written messages, which are written
//     to the new peer instance (native reuse_connection and requeue_sent),
//     and a connection race while this side is
//     itself connecting is won by the side whose msgr2 address is smaller
//     (WAIT to the loser). An admitted CLIENT_IDENT is answered by
//     SERVER_IDENT with a new server cookie and in_seq zero; out_seq becomes
//     zero unless requeued messages remain, which keep their sequences.
//   - Resetting a session (full reset received, or a restarted peer)
//     discards every queued and written message and zeroes both cookies,
//     connect_seq, the peer global sequence, in_seq and out_seq.
//
// Native compares msgr2 addresses with memcmp of entity_addr_t; addrLess
// does the same for its Linux little-endian layout.
//
// Generations: a link's generation increases when it begins a new session:
// on a CLIENT_IDENT the accepting side admits, and on the connecting side
// when it first identifies or receives a SESSION_RESET. A resumption keeps
// it, and repeating an interrupted establishment does not begin another
// session. A Send names the generation it is for and is refused before any
// write when that is not the current one. The accepting side also records,
// in LinkIdentity.PeerRestarted, that the CLIENT_IDENT which began the
// current generation carried a client cookie different from the one of the
// session it replaced: a restarted peer instance. The message envelope
// carries no cookie, so nothing attributes a message to a peer instance.
//
// Send outcomes: a message is queued, then written (from the moment its
// write starts, which is conservative: a frame whose write failed before
// any byte is still written), then acknowledged when an ACK or a message's
// ack sequence covers it. A resumption or partial reset, and without
// resetcheck a peer restart, carries queued and written messages under
// their handles into the session that follows; the generations a message
// was written in are recorded (Outbound.WrittenIn), and an acknowledgement
// names the generation whose peer instance gave it
// (Outbound.AcknowledgedIn): a write in an earlier generation stays
// uncertain, because a previous peer instance may have received it. A
// session reset or Close finishes never-written messages as not sent
// (ErrNotSent) and written ones as uncertain (*OutcomeUnknownError): the
// peer may have received them.
//
// Inbound messages are kept in order, bounded in count and bytes; a
// sequence at or below in_seq (one written again after a resumption) is
// acknowledged and not delivered twice. Overflow closes the link with
// ErrLinkOverflow after the messages already accepted, and so does a frame
// larger than MessageLimit, which the reader refuses before reading it
// (native has no such bound; faulting instead would resume the session and
// the peer would write the same unacknowledged frame again). A message that
// LosslessConfig.Decode refuses is neither acknowledged nor delivered and
// closes the link with ErrLinkMessageRefused (native faults the
// connection instead, and its peer would write the same message again).
// Messages received before a reset stay deliverable with their generation
// (native discards its dispatch queue on reset_session; here they were
// already handed over).
//
// Server side (StatefulServer), as native policy.server: the link never
// connects. A fault requeues the written, unacknowledged messages and goes
// to standby even with messages queued (native _fault), and a Send in
// standby only queues; the queue is written once the peer's
// SESSION_RECONNECT or CLIENT_IDENT continues the session. A reconnect with
// an equal connect sequence is never answered with WAIT, and a connection
// race is always won by the incoming connection (native handle_reconnect and
// handle_existing_connection test policy.server). Dial is refused.
//
// Stricter than native: an authentication refusal (AUTH_BAD_METHOD), an
// IDENT_MISSING_FEATURES answer, a lossy SERVER_IDENT or a feature mismatch
// closes the link instead of retrying forever. Under BoundServer an accepted
// connection that would continue a link whose current session was accepted
// must authenticate the entity and global ID of that session; native looks
// sessions up by the address vector alone.

// LosslessPolicy selects restart and connection ownership rules.
type LosslessPolicy uint8

const (
	// PeerReuse resets retained messages when a peer restarts.
	PeerReuse LosslessPolicy = iota
	// PeerNoReset retains messages and answers changed cookies with a partial reset.
	PeerNoReset
	// StatefulServer only accepts connections and requires a nil Dial.
	StatefulServer
	// BoundServer also requires the same authenticated entity and global ID on resume.
	BoundServer
)

func (p LosslessPolicy) server() bool { return p == StatefulServer || p == BoundServer }

// LosslessConfig configures the lossless sessions of one endpoint.
type LosslessConfig struct {
	// Self is this endpoint's entity type and PeerType its peers'.
	Self, PeerType uint8
	// Name is this endpoint's numeric name, sent as the CLIENT_IDENT and
	// SERVER_IDENT gid (a MON's rank). NameOf, when set, replaces it in the
	// CLIENT_IDENT this endpoint sends and is read at each one (an MDS's
	// messenger name changes with the rank it holds), together with an
	// epoch that changes with every name change, recorded as
	// LinkIdentity.NameEpoch; the SERVER_IDENT gid is AcceptPolicy.ServerID.
	Name   uint64
	NameOf func() (name, epoch uint64)
	// Addresses is this endpoint's address vector, sent in CLIENT_IDENT and
	// SESSION_RECONNECT; its msgr2 entry decides connection races.
	Addresses []ceph.Address
	// Supported and Required are the feature masks sent to a peer; Required
	// includes MSG_ADDR2 and lies within Supported.
	Supported, Required uint64
	Mode                ConnectionMode
	// HandshakeLimit bounds frames before a session is established,
	// MessageLimit after.
	HandshakeLimit, MessageLimit uint32
	// Authenticator returns the authenticator of one outgoing connection.
	Authenticator func() (Authenticator, error)
	// Dial opens a connection to a peer's msgr2 address.
	Dial func(ctx context.Context, address ceph.Address) (net.Conn, error)
	// HandshakeTimeout bounds one outgoing connection attempt; WriteTimeout
	// one frame write. Both default to ten seconds.
	HandshakeTimeout, WriteTimeout time.Duration
	// KeepaliveInterval and KeepaliveTimeout: KEEPALIVE2 is sent every
	// interval, and a transport that received nothing for the timeout
	// faults. Defaults are 15 and 45 seconds respectively.
	KeepaliveInterval, KeepaliveTimeout time.Duration
	// InitialBackoff and MaxBackoff pace reconnection (defaults 0.2 s and
	// 15 s, native ms_initial_backoff and ms_max_backoff).
	InitialBackoff, MaxBackoff time.Duration
	// MaxQueued defaults to 1024 and bounds a link's queued and unacknowledged messages;
	// MaxInboundMessages and MaxInboundBytes its undelivered inbound ones
	// (defaults 64 and MessageLimit). Each inbound message counts its
	// segments plus 64 bytes. The byte bound refuses a message only behind
	// others: one that MessageLimit admitted is always queued when nothing
	// is undelivered.
	MaxQueued, MaxInboundMessages, MaxInboundBytes int
	// Policy defaults to PeerReuse.
	Policy LosslessPolicy
	// Decode, when set, decodes each new inbound message (owned segments)
	// before it is acknowledged; its value is LinkMessage.Decoded and an
	// error closes the link with ErrLinkMessageRefused. It runs on the
	// link's reader with the link locked and must not call the link.
	// Keep decoding bounded. Send admission, dequeue, state snapshots
	// and close wait for it. Never wait for work that needs this lock.
	// DecodeSession is the same with the link and the identity of the
	// session the message arrived in (whose Addresses must not be
	// modified), for decoders that depend on the negotiated features or on
	// state the caller keeps per link (the link only identifies it: no
	// method of it may be called); at most one of the two is set.
	Decode        func(message.Message) (any, error)
	DecodeSession func(*Link, LinkIdentity, message.Message) (any, error)
}

var (
	// ErrLinkOverflow ends a link whose undelivered inbound messages
	// exceeded their bounds or whose peer sent a frame larger than
	// MessageLimit.
	ErrLinkOverflow = errors.New("ceph messenger: lossless peer inbound buffer exceeded")
	// ErrStaleGeneration refuses a send for a session generation that is
	// no longer current.
	ErrStaleGeneration = errors.New("ceph messenger: send for a previous session generation")
	// ErrLosslessRace is the cause of an accepted connection that lost a
	// connection race (answered with WAIT) or was stale.
	ErrLosslessRace = errors.New("ceph messenger: connection lost a race to an existing session")
	// ErrPeerReset is the cause of messages discarded by a session reset.
	ErrPeerReset = errors.New("ceph messenger: lossless session reset")
	// ErrLinkMessageRefused ends a link whose peer sent a message that
	// LosslessConfig.Decode refused.
	ErrLinkMessageRefused = errors.New("ceph messenger: lossless peer message refused")

	errSuperseded = errors.New("ceph messenger: connection attempt superseded")
	// ErrLinkWait means the peer asked this dial to yield to a competing connection.
	ErrLinkWait = errors.New("ceph messenger: peer answered WAIT")
)

// Lossless holds the lossless sessions of one endpoint. It is safe for
// concurrent use.
type Lossless struct {
	config   LosslessConfig
	self     ceph.Address
	instance *Instance
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu     sync.Mutex
	links  map[ceph.Address]*Link
	closed bool
}

// NewLossless validates config and applies its defaults.
func NewLossless(config LosslessConfig) (*Lossless, error) {
	if config.Mode != SecureMode && config.Mode != CRCMode {
		return nil, errors.New("ceph messenger: invalid connection mode")
	}
	if len(config.Addresses) == 0 || config.Required&RequiredFeatures != RequiredFeatures || config.Required&^config.Supported != 0 {
		return nil, errors.New("ceph messenger: invalid lossless session policy")
	}
	defaults := []struct {
		value *time.Duration
		def   time.Duration
	}{
		{&config.HandshakeTimeout, 10 * time.Second}, {&config.WriteTimeout, 10 * time.Second},
		{&config.KeepaliveInterval, 15 * time.Second}, {&config.KeepaliveTimeout, 45 * time.Second},
		{&config.InitialBackoff, 200 * time.Millisecond}, {&config.MaxBackoff, 15 * time.Second},
	}
	for _, d := range defaults {
		if *d.value == 0 {
			*d.value = d.def
		}
		if *d.value < 0 {
			return nil, errors.New("ceph messenger: negative lossless session duration")
		}
	}
	if config.MaxQueued == 0 {
		config.MaxQueued = 1024
	}
	if config.MaxInboundMessages == 0 {
		config.MaxInboundMessages = 64
	}
	if config.MaxInboundBytes == 0 {
		config.MaxInboundBytes = int(config.MessageLimit)
	}
	if config.HandshakeLimit == 0 || config.MessageLimit == 0 || config.MaxInboundBytes <= 0 || config.KeepaliveTimeout <= config.KeepaliveInterval {
		return nil, errors.New("ceph messenger: invalid lossless session bounds")
	}
	if config.Decode != nil && config.DecodeSession != nil {
		return nil, errors.New("ceph messenger: a lossless session has one decoder")
	}
	if config.Policy > BoundServer || (config.Policy.server() && config.Dial != nil) {
		return nil, errors.New("ceph messenger: invalid lossless policy or server dialer")
	}
	config.Addresses = slices.Clone(config.Addresses)
	r := &Lossless{config: config, self: msgr2Of(config.Addresses), links: make(map[ceph.Address]*Link)}
	instance, err := NewInstance()
	if err != nil {
		return nil, err
	}
	r.instance = instance
	r.ctx, r.cancel = context.WithCancel(context.Background())
	return r, nil
}

// NextGlobalSeq takes the endpoint's next global sequence, as native
// AsyncMessenger::get_global_seq does for every identification.
// Zero signals exhaustion. Accept refuses it before sending SERVER_IDENT.
func (r *Lossless) NextGlobalSeq() uint64 { seq, _ := r.instance.nextGlobalSeq(0); return seq }

// LinkKey is the key a Lossless registry holds a peer's link under: the
// msgr2 entry of its address vector, else its first entry. Callers that
// account for peers before a link exists use it to recognize one peer.
func LinkKey(addresses []ceph.Address) ceph.Address { return msgr2Of(addresses) }

func msgr2Of(addresses []ceph.Address) ceph.Address {
	for _, a := range addresses {
		if a.Type == 2 {
			return a
		}
	}
	if len(addresses) == 0 {
		return ceph.Address{}
	}
	return addresses[0]
}

// addrLess is native operator< on entity_addr_t: memcmp of its Linux
// little-endian layout (u32 type, u32 nonce, then sockaddr_in or
// sockaddr_in6 with a host-order family and network-order port).
func addrLess(a, b ceph.Address) bool { return bytes.Compare(addrBytes(a), addrBytes(b)) < 0 }

func addrBytes(a ceph.Address) []byte {
	b := make([]byte, 8, 36)
	binary.LittleEndian.PutUint32(b, a.Type)
	binary.LittleEndian.PutUint32(b[4:], a.Nonce)
	ip := a.Endpoint.Addr()
	switch {
	case !a.Endpoint.IsValid():
		b = append(b, make([]byte, 28)...)
	case ip.Is4():
		b = binary.LittleEndian.AppendUint16(b, 2)
		b = binary.BigEndian.AppendUint16(b, a.Endpoint.Port())
		v4 := ip.As4()
		b = append(b, v4[:]...)
		b = append(b, make([]byte, 20)...)
	default:
		b = binary.LittleEndian.AppendUint16(b, 10)
		b = binary.BigEndian.AppendUint16(b, a.Endpoint.Port())
		b = binary.BigEndian.AppendUint32(b, a.FlowInfo)
		v6 := ip.As16()
		b = append(b, v6[:]...)
		b = binary.LittleEndian.AppendUint32(b, a.ScopeID)
	}
	return b
}

// Close ends every link and dial and returns once their workers have.
func (r *Lossless) Close() {
	r.mu.Lock()
	r.closed = true
	links := make([]*Link, 0, len(r.links))
	for _, l := range r.links {
		links = append(links, l)
	}
	clear(r.links)
	r.mu.Unlock()
	r.cancel()
	for _, l := range links {
		l.mu.Lock()
		l.closeLocked(ErrClosed)
		l.mu.Unlock()
	}
	r.wg.Wait()
}

type linkState uint8

const (
	linkStandby linkState = iota
	linkConnecting
	linkReady
	linkClosed
)

// LinkIdentity is what the current session of a link established.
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
// be modified). Decoded is the value of LosslessConfig.Decode or
// DecodeSession, nil without them.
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
	ClientCookie    uint64
	ServerCookie    uint64
	ConnectSeq      uint64
	InSeq, OutSeq   uint64
}

// Link is the lossless session with one peer. Its methods are safe for
// concurrent use.
type Link struct {
	reg    *Lossless
	key    ceph.Address
	target ceph.Address
	done   chan struct{}

	mu          sync.Mutex
	changed     chan struct{}
	state       linkState
	attempt     uint64
	replacing   bool
	established bool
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
	l := &Link{reg: r, key: key, target: key, done: make(chan struct{}), changed: make(chan struct{}), wake: make(chan struct{}, 1), state: linkConnecting}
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
		l.queue[0].acknowledgedLocked(l.identity.Generation)
		l.queue = l.queue[1:]
		count++
	}
	l.outSeq = count
}

func (l *Link) ackLocked(seq uint64) {
	for len(l.sent) > 0 && l.sent[0].seq <= seq {
		l.sent[0].acknowledgedLocked(l.identity.Generation)
		l.sent = l.sent[1:]
	}
}

// discardLocked finishes every queued and written message: never written
// ones as not sent, written ones as uncertain.
func (l *Link) discardLocked(cause error) {
	for _, o := range l.sent {
		o.finish(SendUncertain, cause)
	}
	for _, o := range l.queue {
		if o.written {
			o.finish(SendUncertain, cause)
		} else {
			o.finish(SendNotSent, cause)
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
	l.state, l.err, l.replacing = linkClosed, cause, false
	l.discardLocked(cause)
	close(l.done)
	l.signal()
}

// installLocked publishes t as the link's transport.
func (l *Link) installLocked(t *Transport) {
	l.attempt++
	l.transport, l.stop = t, make(chan struct{})
	l.state, l.replacing = linkReady, false
	l.lastReceive = time.Now()
	l.ackDue = l.inSeq > 0
	attempt, stop := l.attempt, l.stop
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
	l.startDialLocked(false)
}

// startDialLocked dials the peer in the background.
func (l *Link) startDialLocked(afterWait bool) {
	l.state = linkConnecting
	l.attempt++
	attempt := l.attempt
	l.reg.wg.Add(1)
	go l.redial(attempt, afterWait)
	l.signal()
}

func (l *Link) redial(attempt uint64, afterWait bool) {
	defer l.reg.wg.Done()
	cfg := l.reg.config
	delay := time.Duration(0)
	backoff := cfg.InitialBackoff
	if afterWait {
		delay = cfg.MaxBackoff
	}
	for {
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-l.reg.ctx.Done():
				timer.Stop()
				return
			}
		}
		err := l.connect(l.reg.ctx, attempt, nil)
		if err == nil || errors.Is(err, errSuperseded) {
			return
		}
		if owned, closed := l.attemptFailed(attempt, err, false); !owned || closed {
			return
		}
		if errors.Is(err, ErrLinkWait) {
			delay = cfg.MaxBackoff
		} else {
			delay = backoff
			backoff = min(2*backoff, cfg.MaxBackoff)
		}
	}
}

// ownsLocked reports that attempt is still the link's connection attempt
// in progress (mu held). Only that attempt may install a session, fail the
// link or close it; any other attempt or claim superseded it.
func (l *Link) ownsLocked(attempt uint64) bool {
	return l.attempt == attempt && l.state == linkConnecting
}

// attemptFailed ends the failed connection attempt of attempt when it
// still owns the link: a terminal error, or any error when final (Dial's
// single attempt), closes and removes the link in the same section that
// ends its admission; otherwise the attempt may retry. owned is false when
// the attempt was superseded, and nothing is changed then.
func (l *Link) attemptFailed(attempt uint64, err error, final bool) (owned, closed bool) {
	l.mu.Lock()
	if !l.ownsLocked(attempt) {
		l.mu.Unlock()
		return false, false
	}
	if final || terminalLinkError(err) {
		l.admitting = false
		l.closeLocked(err)
		l.mu.Unlock()
		l.reg.remove(l)
		return true, true
	}
	if l.serverCookie != 0 {
		l.connectSeq++
	}
	l.mu.Unlock()
	return true, false
}

// terminalLinkError reports a failure that retrying cannot change.
func terminalLinkError(err error) bool {
	var refusal *ceph.AuthenticationError
	return errors.As(err, &refusal) || errors.Is(err, ceph.ErrFeatures) || errors.Is(err, ErrSessionPolicy) || errors.Is(err, errGlobalSeqExhausted) || errors.Is(err, ErrClosed)
}

func newCookie() (uint64, error) {
	var p [8]byte
	for {
		if _, err := rand.Read(p[:]); err != nil {
			return 0, err
		}
		if c := binary.LittleEndian.Uint64(p[:]); c != 0 {
			return c, nil
		}
	}
}

// Dial returns the link to the peer whose address vector is target,
// establishing it first when none exists: one connection attempt, whose
// failure is returned and leaves no link. When that attempt identifies a
// new session, admit (if not nil) decides it, without locks, before it is
// installed; a non-nil error refuses it the same way. An existing link is
// returned as it is, established or not, once its first session is no
// longer being set up (admitting). If an accepted connection from the peer
// takes the link over while the attempt is in progress, the attempt no
// longer owns it: its failure ends nothing, and the link is then treated
// as one that already existed (the acceptor admitted the peer). A link
// that closes before it was admitted is replaced as if none existed. ctx
// and Close both end the attempt and admit's context, and Close returns
// only after the attempt has.
func (r *Lossless) Dial(ctx context.Context, target []ceph.Address, admit func(context.Context, LinkIdentity) error) (*Link, error) {
	if r.config.Policy.server() {
		return nil, errors.New("ceph messenger: a server-only lossless session does not dial")
	}
	if len(target) == 0 || !msgr2Of(target).Endpoint.IsValid() {
		return nil, errors.New("ceph messenger: lossless peer needs an address with an endpoint")
	}
	for {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return nil, ErrClosed
		}
		l := r.links[msgr2Of(target)]
		if l == nil {
			l = r.newLinkLocked(target)
			l.attempt = 1
			l.admitting = true
			r.wg.Add(1)
			r.mu.Unlock()
			if owned, err := r.firstAttempt(ctx, l, admit); owned {
				if err != nil {
					return nil, err
				}
				return l, nil
			}
			// Taken over by an accepted connection: its outcome decides,
			// as for a link that already existed.
		} else {
			r.mu.Unlock()
		}
		if out, err := r.await(ctx, l); out != nil || !errors.Is(err, errLinkGone) {
			return out, err
		}
	}
}

// errLinkGone tells Dial that a link it found closed before it was
// admitted, so a new one may be established.
var errLinkGone = errors.New("ceph messenger: link closed before admission")

// await returns l once its first session is no longer being set up, or
// an error once it closed (errLinkGone wrapping its cause).
func (r *Lossless) await(ctx context.Context, l *Link) (*Link, error) {
	for {
		l.mu.Lock()
		closed, admitting, changed, cause := l.state == linkClosed, l.admitting, l.changed, l.err
		l.mu.Unlock()
		switch {
		case closed:
			r.remove(l)
			return nil, fmt.Errorf("%w: %w", errLinkGone, cause)
		case !admitting:
			return l, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.ctx.Done():
			return nil, ErrClosed
		}
	}
}

// firstAttempt runs the first connection attempt of a link Dial created
// (r.wg counted for it). owned is false when another connection took the
// link over; the attempt then ended nothing.
func (r *Lossless) firstAttempt(ctx context.Context, l *Link, admit func(context.Context, LinkIdentity) error) (owned bool, err error) {
	defer r.wg.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.ctx, cancel)()
	err = l.connect(ctx, 1, admit)
	if err == nil {
		// Installed by this attempt; admission ends with it.
		l.mu.Lock()
		l.admitting = false
		closed, cause := l.state == linkClosed, l.err
		l.signal()
		l.mu.Unlock()
		if closed {
			r.remove(l)
			return true, cause
		}
		return true, nil
	}
	if r.ctx.Err() != nil && !errors.Is(err, ErrClosed) && !errors.Is(err, errSuperseded) {
		err = fmt.Errorf("%w: %w", ErrClosed, err)
	}
	owned, _ = l.attemptFailed(1, err, true)
	return owned, err
}

// Live reports that a link to the peer whose address vector is addresses
// exists and is not closed: a CLIENT_IDENT from it continues that link.
func (r *Lossless) Live(addresses []ceph.Address) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	l := r.links[msgr2Of(addresses)]
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.state != linkClosed
}

// MarkDown closes the link to the peer whose address vector is addresses,
// if one exists, with cause: its queued messages finish as not sent and its
// written ones as uncertain, as native mark_down discards a connection's
// queues. A later connection from or to the peer begins a new link. It
// reports whether an open link was closed. A nil cause means ErrClosed.
func (r *Lossless) MarkDown(addresses []ceph.Address, cause error) bool {
	r.mu.Lock()
	l := r.links[msgr2Of(addresses)]
	r.mu.Unlock()
	if l == nil {
		return false
	}
	l.mu.Lock()
	open := l.state != linkClosed
	l.closeLocked(cause)
	l.mu.Unlock()
	r.remove(l)
	return open
}

func (r *Lossless) remove(l *Link) {
	r.mu.Lock()
	if r.links[l.key] == l {
		delete(r.links, l.key)
	}
	r.mu.Unlock()
}

// connect runs one outgoing connection attempt of attempt; admit, when not
// nil, decides a newly identified session before it is installed.
func (l *Link) connect(ctx context.Context, attempt uint64, admit func(context.Context, LinkIdentity) error) (err error) {
	cfg := l.reg.config
	ctx, cancel := context.WithTimeout(ctx, cfg.HandshakeTimeout)
	defer cancel()
	conn, err := cfg.Dial(ctx, l.target)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	published := false
	defer func() {
		stop()
		if !published {
			_ = conn.Close()
		}
		if err != nil && ctx.Err() != nil && !errors.Is(err, errSuperseded) && !terminalLinkError(err) {
			err = ctx.Err()
		}
	}()
	if d, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(d); err != nil {
			return err
		}
	}
	auth, err := cfg.Authenticator()
	if err != nil {
		return err
	}
	stage := "banner"
	channel, err := authenticateChannel(conn, &stage, l.target, cfg.PeerType, auth, cfg.Mode, cfg.HandshakeLimit, cfg.Self)
	if err != nil {
		return err
	}
	first, err := l.firstFrame(attempt)
	if err != nil {
		return err
	}
	if err := channel.write(first.Tag, first.Segments[0]); err != nil {
		return err
	}
	for range maxAcceptFrames {
		f, err := channel.r.Read()
		if err != nil {
			return err
		}
		if len(f.Segments) != 1 {
			return message.ErrFrame
		}
		next, t, err := l.answer(attempt, f, channel)
		if err != nil {
			return err
		}
		if t != nil {
			if admit != nil {
				l.mu.Lock()
				fresh, id := !l.pending.resume, l.pending.identity
				l.mu.Unlock()
				if fresh {
					id.Addresses = slices.Clone(id.Addresses)
					if err := admit(ctx, id); err != nil {
						return err
					}
				}
			}
			if !stop() {
				return ctx.Err()
			}
			if err := conn.SetDeadline(time.Time{}); err != nil {
				return err
			}
			l.mu.Lock()
			defer l.mu.Unlock()
			if !l.ownsLocked(attempt) {
				return errSuperseded
			}
			channel.r.SetLimit(cfg.MessageLimit)
			channel.w.SetLimit(cfg.MessageLimit)
			t.Conn, t.reader, t.writer = conn, channel.r, channel.w
			l.commitLocked()
			l.installLocked(t)
			published = true
			return nil
		}
		if err := channel.write(next.Tag, next.Segments[0]); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: session establishment did not complete", message.ErrFrame)
}

// connectResult carries what an establishing answer decided, applied by
// commitLocked once the transport is published.
type connectResult struct {
	resume       bool
	serverCookie uint64
	peerSeq      uint64
	identity     LinkIdentity
}

// commitLocked applies the establishing answer with the transport (mu
// held).
func (l *Link) commitLocked() {
	c := l.pending
	l.pending = connectResult{}
	if c.resume {
		l.discardRequeuedUpToLocked(c.peerSeq)
		l.resumes++
		return
	}
	l.serverCookie = c.serverCookie
	l.peerGlobalSeq = c.identity.PeerGlobalSeq
	c.identity.Generation = l.identity.Generation
	l.identity = c.identity
	l.established = true
}

// firstFrame is CLIENT_IDENT or SESSION_RECONNECT for attempt.
func (l *Link) firstFrame(attempt uint64) (transport.Frame, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ownsLocked(attempt) {
		return transport.Frame{}, errSuperseded
	}
	var err error
	l.globalSeq, err = l.reg.instance.nextGlobalSeq(0)
	if err != nil {
		return transport.Frame{}, err
	}
	if l.serverCookie != 0 {
		return l.reconnectFrameLocked(), nil
	}
	return l.clientIdentLocked()
}

func (l *Link) reconnectFrameLocked() transport.Frame {
	rc := reconnectRequest{l.reg.config.Addresses, l.clientCookie, l.serverCookie, l.globalSeq, l.connectSeq, l.inSeq}
	return transport.Frame{Tag: transport.SessionReconnect, Segments: [][]byte{rc.payload()}}
}

func (l *Link) clientIdentLocked() (transport.Frame, error) {
	if l.clientCookie == 0 {
		c, err := newCookie()
		if err != nil {
			return transport.Frame{}, err
		}
		l.clientCookie = c
	}
	l.beginSessionLocked()
	cfg := l.reg.config
	name, epoch := cfg.Name, uint64(0)
	if cfg.NameOf != nil {
		name, epoch = cfg.NameOf()
	}
	l.identName, l.identEpoch = name, epoch
	ident := clientIdentification{cfg.Addresses, l.target, name, l.globalSeq, cfg.Supported, cfg.Required, 0, l.clientCookie}
	return transport.Frame{Tag: transport.ClientIdent, Segments: [][]byte{ident.payload()}}, nil
}

// answer handles one frame answering CLIENT_IDENT or SESSION_RECONNECT:
// the next frame to send, or the transport fields of an established
// session (whose state commitLocked applies).
func (l *Link) answer(attempt uint64, f transport.Frame, channel *authenticatedChannel) (transport.Frame, *Transport, error) {
	cfg := l.reg.config
	d := wire.NewDecoder(f.Segments[0])
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ownsLocked(attempt) {
		return transport.Frame{}, nil, errSuperseded
	}
	switch f.Tag {
	case transport.ServerIdent:
		id, err := decodeServerIdentification(d)
		if err != nil {
			return transport.Frame{}, nil, err
		}
		addresses, gid, globalSeq, supported, required, flags, cookie := id.addresses, id.name, id.globalSeq, id.supported, id.required, id.flags, id.cookie
		if !slices.Contains(addresses, l.target) {
			return transport.Frame{}, nil, fmt.Errorf("%w: server identification does not include the target", transport.ErrAuthentication)
		}
		if flags != 0 || cookie == 0 {
			return transport.Frame{}, nil, fmt.Errorf("%w: a lossless session requires flags 0 and a server cookie, got flags %#x", ErrSessionPolicy, flags)
		}
		if cfg.Required&^supported != 0 || required&^cfg.Supported != 0 {
			return transport.Frame{}, nil, fmt.Errorf("%w: peer supports %#x, requires %#x", ceph.ErrFeatures, supported, required)
		}
		features := supported & cfg.Supported
		l.pending = connectResult{serverCookie: cookie, identity: LinkIdentity{Dialed: true, PeerID: gid, Addresses: addresses, PeerGlobalSeq: globalSeq, Features: features, Name: l.identName, NameEpoch: l.identEpoch}}
		return transport.Frame{}, &Transport{GlobalID: channel.globalID, Features: features}, nil
	case transport.SessionReconnectOK:
		seq := d.U64()
		if err := d.Done(); err != nil {
			return transport.Frame{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		if seq > l.sentUpToLocked() {
			// Received more than was ever written: the attempt fails
			// before any session state changes.
			return transport.Frame{}, nil, fmt.Errorf("%w: reconnect acknowledges sequence %d, never written", message.ErrFrame, seq)
		}
		l.pending = connectResult{resume: true, peerSeq: seq}
		return transport.Frame{}, &Transport{GlobalID: channel.globalID, Features: l.identity.Features}, nil
	case transport.SessionRetry:
		seq := d.U64()
		if err := d.Done(); err != nil || seq == ^uint64(0) {
			return transport.Frame{}, nil, fmt.Errorf("%w: invalid session retry", message.ErrFrame)
		}
		l.connectSeq = seq + 1
		return l.reconnectFrameLocked(), nil, nil
	case transport.SessionRetryGlobal:
		seq := d.U64()
		if err := d.Done(); err != nil || seq == ^uint64(0) {
			return transport.Frame{}, nil, fmt.Errorf("%w: invalid global session retry", message.ErrFrame)
		}
		var err error
		l.globalSeq, err = l.reg.instance.nextGlobalSeq(seq)
		if err != nil {
			return transport.Frame{}, nil, err
		}
		return l.reconnectFrameLocked(), nil, nil
	case transport.SessionReset:
		full, err := resetDecision(d, true)
		if err != nil {
			return transport.Frame{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		if full {
			l.resetSessionLocked(ErrPeerReset)
		} else {
			l.serverCookie, l.connectSeq, l.inSeq = 0, 0, 0
		}
		// The session the following CLIENT_IDENT establishes is a new one.
		l.established = true
		f, err := l.clientIdentLocked()
		return f, nil, err
	case transport.Wait:
		if err := d.Done(); err != nil {
			return transport.Frame{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return transport.Frame{}, nil, ErrLinkWait
	case transport.IdentMissingFeatures:
		missing := d.U64()
		if err := d.Done(); err != nil {
			return transport.Frame{}, nil, fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return transport.Frame{}, nil, fmt.Errorf("%w: peer requires 0x%016x", ceph.ErrFeatures, missing)
	}
	return transport.Frame{}, nil, fmt.Errorf("%w: tag %d during session establishment", message.ErrFrame, f.Tag)
}

// answerFrame is a frame an accepting connection sends instead of
// admitting the peer.
type answerFrame struct {
	tag     transport.Tag
	payload []byte
}

// linkClaim is an accepted connection's hold on a link between its
// decision and SERVER_IDENT or RECONNECT_OK having been written.
type linkClaim struct {
	link    *Link
	attempt uint64
	fresh   bool
	resume  bool
	// admits: the link's first session was still being set up when this
	// connection claimed it (it created the link, or took over a Dial's
	// attempt); its outcome ends that admission.
	admits bool
	// restarted: the CLIENT_IDENT carried a client cookie different from
	// the session it replaces (LinkIdentity.PeerRestarted).
	restarted    bool
	serverCookie uint64
	globalSeq    uint64
	inSeq        uint64
}

// reconnectRequest is a decoded SESSION_RECONNECT.
type reconnectRequest struct {
	addresses                  []ceph.Address
	clientCookie, serverCookie uint64
	globalSeq, connectSeq      uint64
	messageSeq                 uint64
}

// reconnectLossless decides a SESSION_RECONNECT on an accepted connection:
// resumed reports a claimed session (RECONNECT_OK follows).
func (a *acceptor) reconnectLossless(d *wire.Decoder, refused *bool) (bool, error) {
	var rc reconnectRequest
	rc.addresses = ceph.DecodeAddresses(d)
	rc.clientCookie, rc.serverCookie = d.U64(), d.U64()
	rc.globalSeq, rc.connectSeq, rc.messageSeq = d.U64(), d.U64(), d.U64()
	if err := d.Done(); err != nil {
		return false, fmt.Errorf("%w: %w", message.ErrFrame, err)
	}
	if len(rc.addresses) == 0 || rc.addresses[0] == (ceph.Address{}) {
		return false, fmt.Errorf("%w: session reconnect has no address", message.ErrFrame)
	}
	a.peer.Addresses = rc.addresses
	a.peer.PeerGlobalSeq, a.peer.PeerCookie = rc.globalSeq, rc.clientCookie
	if err := a.policy.CheckIdentity(a.peer); err != nil {
		*refused = true
		return false, err
	}
	claim, answer, err := a.registry().reconnect(rc, a.peer.Auth)
	if err != nil {
		return false, err
	}
	if claim != nil {
		a.claim = claim
		claim.link.mu.Lock()
		a.peer.Features = claim.link.identity.Features
		claim.link.mu.Unlock()
		return true, nil
	}
	if err := a.write(answer.tag, answer.payload); err != nil {
		return false, err
	}
	if answer.tag == transport.Wait {
		*refused = true
		return false, a.awaitClose(ErrLosslessRace)
	}
	return false, nil
}

// reconnect is native handle_reconnect; auth is the connection's verified
// authentication (BoundServer).
func (r *Lossless) reconnect(rc reconnectRequest, auth PeerAuth) (*linkClaim, answerFrame, error) {
	key := msgr2Of(rc.addresses)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, answerFrame{}, ErrClosed
	}
	l := r.links[key]
	if l == nil {
		r.mu.Unlock()
		return nil, answerFrame{transport.SessionReset, []byte{1}}, nil
	}
	l.mu.Lock()
	r.mu.Unlock()
	defer l.mu.Unlock()
	if l.state != linkClosed {
		if err := r.sameEntityLocked(l, auth); err != nil {
			return nil, answerFrame{}, err
		}
	}
	switch {
	case l.state == linkClosed:
		return nil, answerFrame{transport.SessionReset, []byte{1}}, nil
	case l.replacing:
		return nil, answerFrame{transport.SessionRetryGlobal, u64Payload(l.peerGlobalSeq)}, nil
	case l.clientCookie != rc.clientCookie:
		// Native ResetFrame::Encode(policy.resetcheck).
		full := byte(1)
		if r.config.Policy == PeerNoReset {
			full = 0
		}
		return nil, answerFrame{transport.SessionReset, []byte{full}}, nil
	case l.serverCookie == 0:
		return nil, answerFrame{transport.SessionReset, []byte{0}}, nil
	case l.peerGlobalSeq > rc.globalSeq:
		return nil, answerFrame{transport.SessionRetryGlobal, u64Payload(l.peerGlobalSeq)}, nil
	case l.connectSeq > rc.connectSeq:
		return nil, answerFrame{transport.SessionRetry, u64Payload(l.connectSeq)}, nil
	case l.connectSeq == rc.connectSeq && addrLess(r.self, key) && !r.config.Policy.server():
		return nil, answerFrame{transport.Wait, nil}, nil
	case rc.messageSeq > l.sentUpToLocked():
		// The peer claims messages this side never wrote: close the
		// connection and leave the session as it is.
		return nil, answerFrame{}, fmt.Errorf("%w: reconnect acknowledges sequence %d, never written", message.ErrFrame, rc.messageSeq)
	}
	l.dropTransportLocked()
	l.requeueLocked()
	l.replacing = true
	l.state = linkConnecting
	l.connectSeq, l.peerGlobalSeq = rc.connectSeq, rc.globalSeq
	l.discardRequeuedUpToLocked(rc.messageSeq)
	l.signal()
	return &linkClaim{link: l, attempt: l.attempt, resume: true, inSeq: l.inSeq}, answerFrame{}, nil
}

// clientIdent is native handle_existing_connection for an admitted
// CLIENT_IDENT. A nil claim with a nil error is answered by the frame; a
// nil claim with an error closes the connection without one.
func (r *Lossless) clientIdent(peer AcceptedPeer) (*linkClaim, answerFrame, error) {
	seq, err := r.instance.nextGlobalSeq(0)
	if err != nil {
		return nil, answerFrame{}, err
	}
	key := msgr2Of(peer.Addresses)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, answerFrame{}, ErrClosed
	}
	l := r.links[key]
	fresh := false
	if l != nil {
		l.mu.Lock()
		if l.state == linkClosed {
			l.mu.Unlock()
			l = nil
		}
	}
	if l == nil {
		l = r.newLinkLocked(peer.Addresses)
		fresh = true
		l.mu.Lock()
		// The accepted connection was admitted (Authorize ran before
		// CLIENT_IDENT was answered); the session is not set up yet.
		l.admitting = true
	}
	r.mu.Unlock()
	defer l.mu.Unlock()
	restarted := false
	if !fresh {
		if err := r.sameEntityLocked(l, peer.Auth); err != nil {
			return nil, answerFrame{}, err
		}
		live := l.state == linkReady || l.state == linkStandby
		// Competing dials can have different cookies even after a reset.
		// Report a restart only in the two restart branches below.
		cookieChanged := l.clientCookie != 0 && peer.PeerCookie != 0 && l.clientCookie != peer.PeerCookie
		switch {
		case l.replacing:
			return nil, answerFrame{transport.Wait, nil}, nil
		case l.peerGlobalSeq > peer.PeerGlobalSeq && cookieChanged && !live:
			restarted = true
			// Native stops the existing connection under either policy.
			l.resetSessionLocked(ErrPeerReset)
		case l.peerGlobalSeq > peer.PeerGlobalSeq:
			return nil, answerFrame{}, fmt.Errorf("%w: stale global sequence %d", ErrLosslessRace, peer.PeerGlobalSeq)
		case l.serverCookie != 0 && cookieChanged:
			restarted = true
			if r.config.Policy != PeerNoReset {
				l.resetSessionLocked(ErrPeerReset)
			}
		case l.clientCookie == peer.PeerCookie, live, r.config.Policy.server():
			// Under policy.server the incoming connection wins a race.
		case !addrLess(key, r.self):
			return nil, answerFrame{transport.Wait, nil}, nil
		}
	}
	cookie, err := newCookie()
	if err != nil {
		return nil, answerFrame{}, err
	}
	l.dropTransportLocked()
	l.requeueLocked()
	l.replacing = true
	l.state = linkConnecting
	l.clientCookie, l.peerGlobalSeq = peer.PeerCookie, peer.PeerGlobalSeq
	l.beginSessionLocked()
	l.discardRequeuedUpToLocked(0)
	l.inSeq = 0
	l.serverCookie = cookie
	l.signal()
	return &linkClaim{link: l, attempt: l.attempt, fresh: fresh, admits: l.admitting, restarted: restarted, serverCookie: cookie, globalSeq: seq}, answerFrame{}, nil
}

// sameEntityLocked is the BoundServer check of an accepted connection
// continuing l (l.mu held).
func (r *Lossless) sameEntityLocked(l *Link, auth PeerAuth) error {
	if r.config.Policy != BoundServer || l.identity.Dialed || l.identity.Generation == 0 {
		return nil
	}
	held := l.identity.Auth
	if held.Entity != auth.Entity || held.GlobalID != auth.GlobalID {
		return fmt.Errorf("%w: the session at that address belongs to another entity", ErrPeerIdentity)
	}
	return nil
}

// complete hands t to the claimed link after SERVER_IDENT (presenting
// name) or RECONNECT_OK was written; false when the link moved on or
// closed meanwhile.
func (c *linkClaim) complete(t *Transport, peer AcceptedPeer, name, epoch uint64) bool {
	l := c.link
	l.mu.Lock()
	if c.admits {
		l.admitting = false
	}
	if l.attempt != c.attempt || l.state == linkClosed {
		closed := c.admits && l.state != linkClosed
		if closed {
			// A link whose first session this connection was setting up
			// is not left half set up.
			l.closeLocked(ErrLosslessRace)
		} else if c.admits {
			l.signal()
		}
		l.mu.Unlock()
		if closed {
			l.reg.remove(l)
		}
		return false
	}
	defer l.mu.Unlock()
	if c.resume {
		l.resumes++
	} else {
		l.identity = LinkIdentity{
			Generation: l.identity.Generation, Auth: peer.Auth, PeerID: peer.PeerID,
			Addresses: slices.Clone(peer.Addresses), PeerGlobalSeq: peer.PeerGlobalSeq, Features: peer.Features,
			Name: name, NameEpoch: epoch, PeerRestarted: c.restarted,
		}
		l.established = true
	}
	l.installLocked(t)
	return true
}

// abort releases a claim whose connection failed before completing it: a
// link whose first session the connection was setting up (one it created,
// or one whose Dial attempt it took over) is closed and removed, and an
// established one continues as after a fault.
func (c *linkClaim) abort(error) {
	l := c.link
	l.mu.Lock()
	if c.admits && l.state != linkClosed {
		// Not admitted for use: close it in the same section.
		l.admitting = false
		l.replacing = false
		l.closeLocked(ErrLosslessRace)
		l.mu.Unlock()
		l.reg.remove(l)
		return
	}
	if c.admits {
		l.admitting = false
	}
	if l.attempt != c.attempt || l.state == linkClosed {
		l.mu.Unlock()
		return
	}
	// Continue as a faulted session in the same critical section, so the
	// link is never observed as ready without a transport.
	l.replacing = false
	l.state = linkReady
	l.faultLocked(c.attempt)
	l.mu.Unlock()
}

func (l *Link) writeLoop(t *Transport, attempt uint64, stop chan struct{}) {
	defer l.reg.wg.Done()
	cfg := l.reg.config
	ticker := time.NewTicker(cfg.KeepaliveInterval)
	defer ticker.Stop()
	for {
		var f *transport.Frame
		l.mu.Lock()
		if l.attempt != attempt {
			l.mu.Unlock()
			return
		}
		switch {
		case len(l.controls) > 0:
			c := l.controls[0]
			f = &c
			l.controls = l.controls[1:]
		case l.ackDue:
			l.ackDue = false
			f = &transport.Frame{Tag: transport.Ack, Segments: [][]byte{u64Payload(l.inSeq)}}
		case len(l.queue) > 0:
			o := l.queue[0]
			l.queue = l.queue[1:]
			l.outSeq++
			o.seq, o.written = l.outSeq, true
			o.noteWrittenLocked(l.identity.Generation)
			if o.state == SendQueued {
				o.state = SendWritten
			}
			m := o.message
			m.Sequence, m.AckSequence = o.seq, l.inSeq
			l.sent = append(l.sent, o)
			frame := transport.MessageFrame(m)
			f = &frame
		}
		l.mu.Unlock()
		if f == nil {
			select {
			case <-l.wake:
			case <-stop:
				return
			case now := <-ticker.C:
				l.mu.Lock()
				if l.attempt == attempt && now.Sub(l.lastReceive) >= cfg.KeepaliveTimeout {
					l.mu.Unlock()
					l.fault(attempt)
					return
				}
				e := wire.Encoder{}
				e.U32(uint32(now.Unix()))
				e.U32(uint32(now.Nanosecond()))
				l.controlLocked(transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{e.Data}})
				l.mu.Unlock()
			}
			continue
		}
		if err := t.Conn.SetWriteDeadline(time.Now().Add(cfg.WriteTimeout)); err != nil {
			l.fault(attempt)
			return
		}
		if err := t.writer.Write(*f); err != nil {
			l.fault(attempt)
			return
		}
	}
}

func (l *Link) readLoop(t *Transport, attempt uint64) {
	defer l.reg.wg.Done()
	for {
		f, err := t.reader.Read()
		if errors.Is(err, transport.ErrAborted) {
			continue
		}
		if errors.Is(err, wire.ErrLimit) {
			// A frame over MessageLimit is refused before it is read:
			// unacknowledged, the peer writes the same frame again after
			// every resumption, so the link ends instead of faulting.
			l.mu.Lock()
			if l.attempt == attempt {
				l.closeLocked(fmt.Errorf("%w: inbound frame larger than the frame limit: %w", ErrLinkOverflow, err))
			}
			l.mu.Unlock()
			return
		}
		if err != nil {
			l.fault(attempt)
			return
		}
		ok := true
		switch f.Tag {
		case transport.Message:
			m, err := transport.DecodeMessage(f)
			if err != nil {
				ok = false
				break
			}
			ok = l.received(attempt, m)
		case transport.Ack, transport.Keepalive, transport.KeepaliveAck:
			if len(f.Segments) != 1 || len(f.Segments[0]) != 8 {
				ok = false
				break
			}
			l.mu.Lock()
			if l.attempt != attempt {
				l.mu.Unlock()
				return
			}
			switch f.Tag {
			case transport.Ack:
				// An acknowledgement of a message never written is
				// malformed: it acknowledges nothing, and the fault
				// requeues every written message.
				if seq := binary.LittleEndian.Uint64(f.Segments[0]); seq <= l.outSeq {
					l.ackLocked(seq)
				} else {
					ok = false
				}
			case transport.Keepalive:
				l.controlLocked(transport.Frame{Tag: transport.KeepaliveAck, Segments: [][]byte{slices.Clone(f.Segments[0])}})
				l.poke()
			}
			if ok {
				l.lastReceive = time.Now()
			}
			l.mu.Unlock()
		default:
			ok = false
		}
		if !ok {
			// A malformed frame ends the transport, as native _fault does.
			l.fault(attempt)
			return
		}
	}
}

// received applies one inbound message; false faults the transport.
func (l *Link) received(attempt uint64, m message.Message) bool {
	cfg := l.reg.config
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.attempt != attempt {
		return true
	}
	if sequenceGap(l.inSeq, m.Sequence) {
		l.closeLocked(fmt.Errorf("%w: stateful message sequence gap", message.ErrFrame))
		return true
	}
	if m.Sequence == 0 || m.AckSequence > l.outSeq {
		return false
	}
	l.lastReceive = time.Now()
	l.ackLocked(m.AckSequence)
	l.ackDue = true
	l.poke()
	if m.Sequence <= l.inSeq {
		return true // written again after a resumption
	}
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	if len(l.inbound) >= cfg.MaxInboundMessages || len(l.inbound) > 0 && l.inboundTotal+size > cfg.MaxInboundBytes {
		l.closeLocked(fmt.Errorf("%w: %w", ErrLinkOverflow, wire.ErrLimit))
		return true
	}
	m.Front, m.Middle, m.Data = slices.Clone(m.Front), slices.Clone(m.Middle), slices.Clone(m.Data)
	var decoded any
	// Keep admission, decoding and publication in one critical section.
	// A reset or transport replacement must not separate the identity
	// used for decoding from the sequence we acknowledge and deliver.
	if cfg.Decode != nil || cfg.DecodeSession != nil {
		var err error
		if cfg.Decode != nil {
			decoded, err = cfg.Decode(m)
		} else {
			decoded, err = cfg.DecodeSession(l, l.identity, m)
		}
		if err != nil {
			// Neither acknowledged nor delivered.
			l.closeLocked(fmt.Errorf("%w: type %#x version %d: %w", ErrLinkMessageRefused, m.Type, m.Version, err))
			return true
		}
	}
	l.inSeq = m.Sequence
	l.inbound = append(l.inbound, LinkMessage{Generation: l.identity.Generation, Identity: l.identity, Message: m, Decoded: decoded})
	l.inboundBytes = append(l.inboundBytes, size)
	l.inboundTotal += size
	l.signal()
	return true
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
// current or the queue is full. ctx bounds only that decision: a queued
// message is never withdrawn.
func (l *Link) Send(ctx context.Context, generation uint64, m message.Message) (*Outbound, error) {
	if err := ctx.Err(); err != nil {
		return nil, notSent(err)
	}
	if m.FrameSize() > uint64(l.reg.config.MessageLimit) {
		return nil, notSent(fmt.Errorf("%w: message frame larger than the frame limit", wire.ErrLimit))
	}
	// Admit before copying: a refused Send copies nothing. The slot stays
	// reserved while the message is copied outside the lock.
	l.mu.Lock()
	if err := l.admitSendLocked(generation); err != nil {
		l.mu.Unlock()
		return nil, err
	}
	l.reserved++
	l.mu.Unlock()
	o := &Outbound{link: l, generation: generation, done: make(chan struct{})}
	o.message = message.Message{
		Transaction: m.Transaction, Type: m.Type, Priority: m.Priority, Version: m.Version, CompatVersion: m.CompatVersion,
		Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data),
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reserved--
	if err := l.admitSendLocked(generation); err != nil {
		return nil, err
	}
	l.queue = append(l.queue, o)
	if l.state == linkStandby && !l.reg.config.Policy.server() {
		if l.serverCookie != 0 {
			l.connectSeq++
		}
		l.startDialLocked(false)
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
// reserved messages leave room under MaxQueued (mu held).
func (l *Link) admitSendLocked(generation uint64) error {
	switch {
	case l.state == linkClosed:
		return notSent(l.err)
	case generation != l.identity.Generation:
		return notSent(ErrStaleGeneration)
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
	id := l.identity
	id.Addresses = slices.Clone(id.Addresses)
	return LinkState{
		Closed: l.state == linkClosed, Ready: l.state == linkReady, Err: l.err, Identity: id,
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

// SendState is a send's outcome so far.
type SendState uint8

const (
	// SendQueued: not yet written.
	SendQueued SendState = iota
	// SendWritten: written at least once, not acknowledged.
	SendWritten
	// SendAcknowledged: the peer's messenger received it (final).
	SendAcknowledged
	// SendNotSent: discarded before any write (final).
	SendNotSent
	// SendUncertain: written, then discarded unacknowledged (final).
	SendUncertain
)

// maxWrittenGenerations bounds Outbound.WrittenIn: one entry per session a
// carried message was written in.
const maxWrittenGenerations = 32

// Outbound is one queued message's send handle.
type Outbound struct {
	link       *Link
	message    message.Message
	generation uint64
	seq        uint64
	written    bool
	state      SendState
	cause      error
	done       chan struct{}
	// writtenIn lists the generations the message was written in, in
	// order; writtenMore counts later ones beyond the bound. lastWritten
	// is the generation of the latest write, kept apart from the bounded
	// list so a rewrite in that generation is not counted again once the
	// list is full. ackedIn is the generation of the acknowledgement.
	writtenIn   []uint64
	writtenMore uint64
	lastWritten uint64
	ackedIn     uint64
}

func (o *Outbound) finish(state SendState, cause error) { // link mu held
	if o.state >= SendAcknowledged {
		return
	}
	o.state, o.cause = state, cause
	close(o.done)
}

func (o *Outbound) acknowledgedLocked(generation uint64) {
	if o.state < SendAcknowledged {
		o.ackedIn = generation
	}
	o.finish(SendAcknowledged, nil)
}

func (o *Outbound) noteWrittenLocked(generation uint64) {
	if len(o.writtenIn) > 0 && o.lastWritten == generation {
		return
	}
	o.lastWritten = generation
	if len(o.writtenIn) < maxWrittenGenerations {
		o.writtenIn = append(o.writtenIn, generation)
	} else {
		o.writtenMore++
	}
}

// Generation is the session generation the message was sent for.
func (o *Outbound) Generation() uint64 { return o.generation }

// WrittenIn returns the generations the message was written in, in order
// (the first one is Generation unless it was carried before its first
// write), at most 32 of them; more counts the later ones not listed. A
// write in a generation other than AcknowledgedIn stays uncertain: that
// session's peer instance may have received the message.
func (o *Outbound) WrittenIn() (generations []uint64, more uint64) {
	o.link.mu.Lock()
	defer o.link.mu.Unlock()
	return slices.Clone(o.writtenIn), o.writtenMore
}

// AcknowledgedIn is the generation whose peer acknowledged the message,
// zero unless the outcome is SendAcknowledged.
func (o *Outbound) AcknowledgedIn() uint64 {
	o.link.mu.Lock()
	defer o.link.mu.Unlock()
	return o.ackedIn
}

// Done is closed once the outcome is final.
func (o *Outbound) Done() <-chan struct{} { return o.done }

// State returns the outcome so far and, when final and not acknowledged,
// its cause.
func (o *Outbound) State() (SendState, error) {
	o.link.mu.Lock()
	defer o.link.mu.Unlock()
	return o.state, o.cause
}

// Result returns nil once acknowledged, an error wrapping ErrNotSent when
// discarded before any write, or an *OutcomeUnknownError when written and
// then discarded. ctx bounds only this wait.
func (o *Outbound) Result(ctx context.Context) error {
	select {
	case <-o.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	state, cause := o.State()
	switch state {
	case SendAcknowledged:
		return nil
	case SendNotSent:
		return notSent(cause)
	}
	return &OutcomeUnknownError{Cause: cause}
}
