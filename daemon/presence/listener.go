package presence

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
	cephcommand "github.com/JSYoo5B/ceph-msgr-go/ceph/command"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrPeerLimit refuses admission when the open or pending peer limit is reached.
var ErrPeerLimit = errors.New("ceph: peer or pending-session limit reached")

// ErrPeerOverflow ends a Peer whose undelivered inbound messages
// exceeded its bounds. Accepted messages still drain before it.
var ErrPeerOverflow = fmt.Errorf("ceph: peer message buffer exceeded: %w", messenger.ErrLimitExceeded)

// ErrPeerDenied is the cause recorded for a peer the Authorize hook
// refused, or every peer when no hook is set.
var ErrPeerDenied = errors.New("ceph: peer not authorized")

// ListenerOptions configures mgr.Daemon.Listen.
type ListenerOptions struct {
	// Listener is a TCP listener the consumer bound; Listen owns it from
	// then on and Close closes it.
	Listener net.Listener
	// Addresses is the address vector this MGR advertises in its beacon.
	// SERVER_IDENT carries it exactly, so a stock OSD keeps the session
	// across maps that publish the same vector, and a peer's CLIENT_IDENT
	// target must be one of its entries. Every entry is a msgr2 address with
	// an endpoint. That the entries reach Listener is the consumer's.
	Addresses []ceph.Address
	// ConnectionMode is the one mode accepted; a peer offering only the
	// other one is refused with AUTH_BAD_METHOD.
	ConnectionMode messenger.ConnectionMode
	// Authorize admits an authenticated, identified peer before
	// SERVER_IDENT is sent. A nil hook refuses every peer. It runs on that
	// peer's handshake goroutine with a context ending with the handshake
	// (timeout or Close); Close waits for it to return.
	Authorize func(context.Context, PeerIdentity) error
	// MaxHandshakes bounds concurrent handshakes (default 16, at most
	// 1024); a connection beyond it is closed at once. HandshakeTimeout
	// bounds one handshake (default 10 s).
	MaxHandshakes    int
	HandshakeTimeout time.Duration
	// MaxPeers bounds published sessions not yet closed, accepted or not
	// (default 256, at most 65536). MaxPendingPeers bounds published
	// sessions waiting for Accept (default min(16, MaxPeers), at most
	// MaxPeers). Authorization reserves space against both limits before
	// SERVER_IDENT and refuses a peer that would exceed either.
	MaxPeers        int
	MaxPendingPeers int
	// MaxBufferedMessages and MaxBufferedBytes bound one peer's undelivered
	// inbound messages (defaults 64 and the frame limit).
	// MaxBufferedBytes ranges from 1 KiB to 1 GiB. See ErrPeerOverflow.
	// Each message counts its segments plus 64 bytes, twice when decoded.
	// The byte bound refuses a message only behind others: one
	// MaxFrameSize admitted is always queued when nothing is undelivered.
	MaxBufferedMessages int
	MaxBufferedBytes    int
	// MaxFrameSize bounds one frame of a published session (default the
	// daemon's); frames before publication are bounded to 64 KiB.
	MaxFrameSize      uint32
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
}

// PeerCaps are the MGR caps of the peer's authenticated service ticket.
// AllowAll is the ticket's allow_all flag, kept apart from Text, the caps
// string. Neither is interpreted here. For a dial to a Tentacle v20.2.6
// or Umbrella v21.2.2 MGR, set Text to the entity's configured MGR caps
// and leave AllowAll false.
type PeerCaps struct {
	AllowAll bool
	Text     string
}

// PeerIdentity is what one accepted connection established. It holds no
// key or ticket material.
type PeerIdentity struct {
	// Generation identifies the connection: the SERVER_IDENT global
	// sequence, increasing over the daemon's accepted connections. Zero
	// before SERVER_IDENT (in Authorize).
	Generation uint64
	// Entity is the authenticated principal from the verified ticket.
	Entity string
	// EntityType is the verified ticket type, matching HELLO.
	EntityType uint32
	// GlobalID and expiry come from the ticket. SecretID identifies the
	// rotating MGR secret that sealed it.
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          PeerCaps
	// MgrGlobalID is the SERVER_IDENT numeric name this connection was
	// sent: a MGR daemon's global ID, or an MDS daemon's messenger name at
	// the handshake (mds.Daemon.SetMessengerName).
	MgrGlobalID uint64
	// The peer's CLIENT_IDENT: its address vector, the target it dialed,
	// numeric name, global sequence, feature masks, flags and cookie.
	// PeerID binds to the ticket's OSD ID or CLIENT or MGR global ID.
	// MON rank and MDS number are unauthenticated claims.
	Addresses     []ceph.Address
	Target        ceph.Address
	PeerID        uint64
	PeerGlobalSeq uint64
	PeerSupported uint64
	PeerRequired  uint64
	PeerFlags     uint64
	PeerCookie    uint64
	// Features is the negotiated set; Remote the socket peer.
	Features       uint64
	ConnectionMode messenger.ConnectionMode
	Remote         netip.AddrPort
}

// InboundMessage is one message received from a peer, with owned copies
// of its segments. Exactly one of the decoded fields is set for a MGR
// daemon message of its type; every other type is
// delivered raw only.
type InboundMessage struct {
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Open    *cephmgr.MgrDaemonOpen
	Update  *cephmgr.MgrDaemonUpdate
	Report  *PeerReport
	PGStats *cephmgr.PGStats
	Close   *PeerClose
	Command *PeerCommand
}

// ListenerRefusal is one connection that did not become a session.
// Refused distinguishes a deliberate refusal from a failure (timeout,
// transport loss or malformed input). Reason is the cause's text, which
// carries no key material; Entity is set once a ticket verified.
type ListenerRefusal struct {
	// Sequence numbers refusals and failures from 1 in listener order.
	Sequence uint64
	Time     time.Time
	Remote   netip.AddrPort
	Stage    string
	Refused  bool
	Reason   string
	Entity   string
	Err      error
}

// ListenerState is a local view without I/O.
type ListenerState struct {
	Closed       bool
	Err          error
	Bound        net.Addr
	Advertised   []ceph.Address
	Handshakes   int
	Peers        int
	Pending      int
	Accepted     uint64 // Published sessions.
	Refused      uint64 // Deliberate refusals, including MaxHandshakes overflow.
	Failed       uint64 // Handshakes ending otherwise.
	Recent       []ListenerRefusal
	LastAccepted PeerIdentity
}

// Listener accepts sessions for a MGR daemon. Its methods are safe for concurrent use.
//
// The MGR role listens with mgr.Daemon.Listen and
// the MDS messenger hands it its MGR command peers.
//
// A Listener accepts msgr2.1 connections from stock daemons and clients on
// a listener the consumer bound, as the MGR its mgr.Daemon is: it verifies
// each peer's CephX MGR service authorizer against the daemon's rotating
// MGR secrets (exact secret ID), answers the native challenge,
// authenticates both transcripts, identifies itself as MGR(global ID) with
// the advertised address vector, and publishes an authenticated per-peer
// session. It decides nothing about the peer: the consumer's Authorize
// hook admits or refuses each authenticated peer (deny by default), and
// what the messages mean, every reply and every role decision stay with
// the consumer. The wire contract and its refusals are messenger.Accept
// and internal/cephx.ServiceVerifier. See the
// native policy in ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc
// (stateless_server policy for OSDs and MDSs requiring SERVER_LUMINOUS, the default
// stateless_server(0) for clients and managers, ms_handle_fast_authentication caps
// handling) and ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc
// handle_auth_request.
//
// MON, MDS, MGR, OSD and CLIENT peers use the selected ConnectionMode
// without compression. A peer session is lossy, like native: its loss ends it, and a
// stock peer reconnects on its own as a new session with a new Generation;
// nothing is resumed or replayed.
//
// Inbound messages are delivered in order with their raw segments; the
// MGR daemon messages are also decoded, and a
// malformed one ends the session as native decode failure does. Outbound,
// the consumer sends MMgrConfigure and OSD scrub and recovery requests
// through Peer. Close acknowledgements and command replies use the
// connection-bound handles PeerClose and PeerCommand.
type Listener interface {

	// Accept returns the next published peer session in publication order.
	// ctx bounds only this wait; a canceled wait consumes nothing, also with a
	// peer queued. Cancellation is decided under the listener lock immediately
	// before the dequeue, so a peer published after ctx ends, even one
	// published while this call waits for the lock, stays queued. Under the
	// lock only ctx's Done channel is received from, without blocking; no
	// method of ctx runs while the lock is held. After Close or a listener
	// failure it returns the terminal cause once no published peer is waiting.
	Accept(ctx context.Context) (*Peer, error)

	// WaitRefusal returns the oldest kept refusal or failure record whose
	// Sequence exceeds after, waiting for one under ctx, which bounds only this
	// wait. Only the latest 32 records are kept.
	WaitRefusal(ctx context.Context, after uint64) (ListenerRefusal, error)

	// State returns a local snapshot.
	State() ListenerState

	// Close is idempotent: it closes the listener, every handshake and every
	// published session, accepted or not, and waits for their workers and any
	// Authorize call in progress.
	Close() error
}

func init() {
	daemon.RegisterPeer(func(options ListenerOptions, id PeerIdentity, commands bool, tr *messenger.Transport, c messenger.Config) (*Peer, *messenger.Session) {
		p := &Peer{options: options, identity: id, commandsOnly: commands, changed: make(chan struct{})}
		c.OnMessage, c.OnClose = p.enqueue, p.closed
		p.session = messenger.New(tr, c)
		return p, p.session
	})
}

// Peer is one published daemon or client session. Its methods are safe for
// concurrent use.
//
// Inbound, a peer's MMgrOpen, MMgrUpdate, MMgrReport, MPGStats, MMgrClose,
// MMgrCommand and MCommand are decoded in arrival order by internal/proto/mgr
// and internal/proto/command and delivered beside their raw
// segments; a malformed one ends the session. A report's packed counters
// are read against the declarations of the same connection
// (mgr.MgrCounterSchema): a new session, also of the same stock daemon
// after it reconnects, starts with no declarations, as the stock sender
// does. Those declarations are retained for the connection's life within
// mgr.MaxMgrCounterSchemaTypes paths and mgr.MaxMgrCounterSchemaPathBytes
// path bytes; a report that would pass either ends the session with an
// error wrapping messenger.ErrLimitExceeded, its declarations uncommitted (native
// keeps them without a bound). Nothing is interpreted beyond the wire: a
// non-service OSD's open, the metric payloads, the PG statistics, a close
// and a command mean what the consumer decides.
//
// The consumer can send Configure and, on an OSD session, Scrub and
// ForceRecovery. Replies include the acknowledgement of a received close
// (PeerClose.Acknowledge, native handle_close's echo) and the reply to a
// received command (PeerCommand.Reply, in the family it came in, with its
// TID). A close or command carries a reply handle bound to the connection
// that received it and to the message family and TID it carried, captured
// at receipt. Editing the exported fields does not change the handle.
//
// A handle answers at most once. Under the peer lock, an answer through a
// spent or busy handle fails with ErrReplyDuplicate. An open handle whose
// connection has ended fails with ErrReplyExpired. Both refusals wrap
// messenger.ErrNotSent for this attempt. Neither reopens the handle.
// If ctx ends before the original attempt starts writing, the caller can
// retry on the same live connection after that attempt returns the context
// error wrapped with messenger.ErrNotSent.
//
// A nil error means the frame was written to the socket. It does not
// confirm processing by the peer. A messenger.OutcomeUnknownError means
// the write started and its outcome is uncertain. Both spend the handle.
// A stock client can resend its pending commands with the same TID on a
// new connection. Each arrives as a new command with its own handle.
type Peer struct {
	options      ListenerOptions
	commandsOnly bool
	identity     PeerIdentity
	session      *messenger.Session

	mu      sync.Mutex
	changed chan struct{}
	queue   []InboundMessage
	sizes   []int
	bytes   int
	err     error

	// schema is the connection's counter declarations; only the session's
	// reader (enqueue) uses it.
	schema mgr.MgrCounterSchema
}

func (p *Peer) signal() { close(p.changed); p.changed = make(chan struct{}) } // mu held

func (id PeerIdentity) clone() PeerIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

// Identity returns the connection's identity; its slices are copies.
func (p *Peer) Identity() PeerIdentity { return p.identity.clone() }

// enqueue runs on the session's reader, one message at a time and in
// order. A decoded message counts twice toward MaxBufferedBytes: its raw
// segments and its decoded copy.
func (p *Peer) enqueue(m message.Message) error {
	in := InboundMessage{
		Sequence: m.Sequence, Transaction: m.Transaction, Type: m.Type, Priority: m.Priority,
		Version: m.Version, CompatVersion: m.CompatVersion,
		Front: slices.Clone(m.Front), Middle: slices.Clone(m.Middle), Data: slices.Clone(m.Data),
	}
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	decoded, err := p.decode(m, &in)
	if err != nil {
		return err
	}
	if decoded {
		size *= 2
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		// The session's close callback ran while its reader still held
		// this message: Next may already have returned the terminal cause,
		// so nothing is queued after it.
		return p.err
	}
	if len(p.queue) >= p.options.MaxBufferedMessages || len(p.queue) > 0 && p.bytes+size > p.options.MaxBufferedBytes {
		return ErrPeerOverflow
	}
	p.queue = append(p.queue, in)
	p.sizes = append(p.sizes, size)
	p.bytes += size
	p.signal()
	return nil
}

func (p *Peer) closed(err error) {
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	p.signal()
	p.mu.Unlock()
}

// Next returns the oldest undelivered inbound message. Accepted messages
// drain before the terminal cause, and none is accepted after the close
// callback recorded that cause. ctx bounds only this wait; a canceled wait
// consumes nothing, also with a message queued. As in Accept, cancellation
// is decided under the peer's queue lock immediately before the dequeue.
func (p *Peer) Next(ctx context.Context) (InboundMessage, error) {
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
			return m, nil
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

// Done is closed when the session has ended; Err is then its terminal
// cause (messenger.ErrClosed after Close).
func (p *Peer) Done() <-chan struct{} { return p.session.Done() }

// Err returns the session's terminal cause, or nil while it is live.
func (p *Peer) Err() error { return p.session.Err() }

// Close ends the session and waits for its workers. The stock peer sees a
// connection reset and reconnects as a new session.
func (p *Peer) Close() error {
	p.session.Fail(messenger.ErrClosed)
	p.session.Wait()
	return nil
}

func (p *Peer) decode(m message.Message, in *InboundMessage) (bool, error) {
	limit := p.options.MaxFrameSize
	generation := p.identity.Generation
	if p.commandsOnly && m.Type != ceph.TellCommandMessage {
		// The MDS role's acceptor decodes MCommand alone; a stock MDS
		// dispatches nothing else from these peers in part 1.
		return false, nil
	}
	var err error
	switch m.Type {
	case ceph.MgrOpenMessage:
		var o cephmgr.MgrDaemonOpen
		if o, err = mgr.DecodeMgrDaemonOpen(m, limit); err == nil {
			in.Open = &o
		}
	case ceph.MgrUpdateMessage:
		var u cephmgr.MgrDaemonUpdate
		if u, err = mgr.DecodeMgrDaemonUpdate(m, limit); err == nil {
			in.Update = &u
		}
	case ceph.MgrReportMessage:
		var r cephmgr.MgrDaemonReport
		if r, err = mgr.DecodeMgrDaemonReport(m, limit); err == nil {
			var counters []cephmgr.MgrCounterValue
			if counters, err = p.schema.Apply(r); err == nil {
				in.Report = &PeerReport{MgrDaemonReport: r, Counters: counters}
			}
		}
	case ceph.PGStatsMessage:
		var s cephmgr.PGStats
		if s, err = mgr.DecodePGStats(m, limit); err == nil {
			in.PGStats = &s
		}
	case ceph.MgrCloseMessage:
		var c mgr.MgrDaemonClose
		if c, err = mgr.DecodeMgrDaemonClose(m, limit); err == nil {
			in.Close = &PeerClose{DaemonName: c.DaemonName, ServiceName: c.ServiceName, Generation: generation, close: c, handle: &peerReply{peer: p}}
		}
	case ceph.MgrCommandMessage, ceph.TellCommandMessage:
		var c cephcommand.MgrCommandRequest
		if c, err = command.DecodeMgrCommandRequest(m, limit); err == nil {
			in.Command = &PeerCommand{Family: m.Type, Transaction: m.Transaction, FSID: c.FSID, Command: c.Command,
				Input: slices.Clone(m.Data), Generation: generation, handle: &peerReply{peer: p, family: m.Type, transaction: m.Transaction}}
		}
	default:
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("ceph: peer %s message type %#x refused: %w", p.identity.Entity, m.Type, err)
	}
	return true, nil
}

// Configure sends MMgrConfigure 4/1 to the peer: the reporting period and
// threshold and any OSD perf-metric queries or metric configuration, all
// the consumer's (native DaemonServer sends one in reply to every open and
// again when its configuration changes). An MDS metric configuration goes
// as absent to a peer without SERVER_PACIFIC, as native should_encode
// decides; only MDS peers negotiate it here. The outcomes are those of a
// reply: nil once written to the socket, messenger.ErrNotSent, or a
// messenger.OutcomeUnknownError. A MGR command peer of the MDS messenger
// (mds.Messenger.AcceptCommand) is refused before anything is sent: a stock
// MDS sends its command peers no MMgrConfigure.
func (p *Peer) Configure(ctx context.Context, c cephmgr.MgrConfigureData) error {
	if p.commandsOnly {
		return daemon.NotSent(errors.New("ceph: an MDS command peer is sent no MMgrConfigure"))
	}
	m, err := mgr.EncodeMgrConfigure(c, p.identity.Features, p.options.MaxFrameSize)
	return p.deliver(ctx, m, err)
}

// ErrPeerType indicates that a request cannot be sent to this peer role.
var ErrPeerType = errors.New("ceph: message not sent to this peer type")

// Scrub sends MOSDScrub2 on this accepted OSD session. The caller
// selects the primary, epoch, PGs and repair or deep flags. A nil error
// means the request was written. Scheduling has no acknowledgement.
// Other peers return ErrPeerType with messenger.ErrNotSent. A partial
// write can return a messenger.OutcomeUnknownError.
func (p *Peer) Scrub(ctx context.Context, s cephosd.OSDScrub2) error {
	if p.commandsOnly || p.identity.EntityType != ceph.EntityTypeOSD {
		return daemon.NotSent(ErrPeerType)
	}
	m, err := osd.EncodeOSDScrub2(s, p.options.MaxFrameSize)
	return p.deliver(ctx, m, err)
}

// ForceRecovery sends MOSDForceRecovery 2/2 on this accepted OSD
// session with the supplied PGs and option bits unchanged. A nil error
// means written. The OSD does not acknowledge scheduling or cancellation.
// A wrong peer (ErrPeerType) or missing SERVER_MIMIC (ceph.ErrFeatures)
// returns messenger.ErrNotSent. A partial write can return a
// messenger.OutcomeUnknownError.
func (p *Peer) ForceRecovery(ctx context.Context, r cephosd.OSDForceRecovery) error {
	if p.commandsOnly || p.identity.EntityType != ceph.EntityTypeOSD {
		return daemon.NotSent(ErrPeerType)
	}
	const mimic = 1<<ceph.FeatureServerMimic | 1<<ceph.FeatureServerJewel
	if p.identity.Features&mimic != mimic {
		return daemon.NotSent(ceph.ErrFeatures)
	}
	m, err := osd.EncodeOSDForceRecovery(r, p.options.MaxFrameSize)
	return p.deliver(ctx, m, err)
}

func (p *Peer) deliver(ctx context.Context, m message.Message, err error) error {
	if err != nil {
		return daemon.NotSent(err)
	}
	p.mu.Lock()
	cause := p.err
	p.mu.Unlock()
	if cause != nil {
		return daemon.NotSent(cause)
	}
	return p.session.Deliver(ctx, m)
}
