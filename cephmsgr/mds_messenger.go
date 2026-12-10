package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The MDS messenger (internal/mdsrole parts 2 and 4, and the command peers
// of part 1). A stock MDS serves one messenger on its address vector with a
// policy per peer type (ceph/ceph/blob/v20.2.4/src/ceph_mds.cc main):
// lossless_peer(UID) for MDS peers (not lossy, not server, standby, no reset
// check), stateful_server(0) for CLIENTs (not lossy, server, standby, reset
// check) and the default lossy_client(OSDREPLYMUX), which also governs the
// MGRs that connect to it. MDSDaemon.Serve is that messenger for this
// daemon, on a listener the consumer bound at one of the daemon's
// Addresses (MDSDaemonOptions.Addresses, which SERVER_IDENT carries and a
// peer's CLIENT_IDENT target must belong to). After authentication it
// dispatches each accepted connection by the peer's entity type:
//
//   - MDS: a lossless MDS-peer session (MDSPeer), which this side may also
//     dial (DialPeer); either side may connect, and a connection race is
//     decided by the msgr2 addresses (WAIT to the loser).
//   - CLIENT: a server-side lossless CLIENT session (MDSClientSession),
//     which this side never dials.
//   - MGR: a lossy command session (AcceptCommand, a Peer decoding only
//     MCommand, PeerCommand.Reply answering with MCommandReply), the
//     `ceph tell mds.<name>` path of a MGR.
//
// Other entity types are refused at HELLO. The rotating MDS secrets verify
// every authorizer by exact secret ID, so a peer is admitted only once
// WaitRotatingKeys has returned a set holding its ticket's secret ID.
//
// Identity. A peer's HELLO type must be its ticket's entity type. A CLIENT's
// and a MGR's CLIENT_IDENT numeric name must be the ticket's global ID; an
// MDS peer's numeric name (its messenger name: MDSRankNone, its rank, or its
// GID in standby-replay) is published as presented and is not covered by
// authentication (Decision (identity) of internal/mdsrole). SERVER_IDENT
// names this daemon by its messenger name at the handshake. A dialed MDS
// session authenticates with an MDS service authorizer from the daemon's
// ticket, presents HELLO type MDS, CLIENT_IDENT numeric name the messenger
// name at that identification and the daemon's address vector; its peer
// proves only the MDS service secret, so a dialed peer's identity has no
// entity. A stock MDS, like this one, takes a fresh random nonce for every
// endpoint instance: the address vector, with its nonce, is the consumer's
// (MDSDaemonOptions.Addresses), and a restarted instance of this daemon
// should present a new one.
//
// Messenger name. SetMessengerName with a different name closes every
// MDS-peer session this messenger holds, with ErrMDSMessengerRenamed
// (Decision: a rank change starts a new generation of every MDS-peer
// session; here the peer handle ends and the next DialPeer, or the peer's
// next connection, begins a new one presenting the new name). A session
// being established when the name changes, whose identification presented
// the earlier name, is closed the same way when it would be published:
// DialPeer returns ErrMDSMessengerRenamed and AcceptPeer never returns it.
// Every change counts, so a name changed away and back still ends them.
// CLIENT and command sessions are kept: no client keys anything on the
// name.
//
// Sessions. MDS-peer sessions follow the OSD role's cluster sessions
// (osd_cluster.go) message for message: resumption without duplicates, a
// full SESSION_RESET from a peer without the session, a partial reset on a
// changed client cookie and a restarted peer continuing the session (both
// keep the queued and written messages), generations from 1 that every
// CLIENT_IDENT or SERVER_IDENT begins and a resumption keeps,
// PeerRestarted, and the send outcomes with WrittenIn and AcknowledgedIn.
// CLIENT sessions are native stateful_server: a transport fault leaves the
// session in standby, whatever is queued, until the client resumes it
// (SESSION_RECONNECT, which is never answered with WAIT); a reconnect for a
// session this side does not hold, or a client that identifies with a new
// client cookie (it restarted), gets a full reset: the previous session's
// queued and written messages finish as not sent or uncertain and the new
// one begins a new generation with PeerRestarted. A connection racing an
// existing session wins (policy.server). Stricter than native: a client
// whose CLIENT_IDENT has the lossy flag or no cookie is refused (native
// would serve it as lossless anyway), and a connection that would continue
// a client session at the same address vector must authenticate the same
// entity and global ID as that session (a stock MDS looks sessions up by
// the address vector alone). A client's address vector is a TYPE_ANY
// address with its own random nonce, so two clients never share a session.
//
// Admission. AuthorizePeer, AuthorizeClient and AuthorizeCommand admit or
// refuse each connection that would begin a session (deny by default), and
// each CLIENT_IDENT that continues one; a resumption is not authorized
// again. MarkDown ends the sessions of an address vector, as a stock MDS
// marks a failed rank's or an evicted client's address down; the library
// reads no MDSMap and calls it never on its own.
//
// Inbound. Every frame is bounded by MaxFrameSize (the 41-byte header and
// every segment) before allocation, and the undelivered messages of each
// session by MaxBufferedMessages and MaxBufferedBytes; overflow ends that
// session with an error wrapping messenger.ErrLimitExceeded. MDS-peer and CLIENT
// messages are decoded on receipt, before they are acknowledged
// (mds_peer.go, mds_client_session.go): a refusal ends the session with an
// error wrapping ErrMalformedMessage and the message is neither
// acknowledged nor delivered.
//
// Nothing is sent on the consumer's behalf: no MDSMap share, no session
// open, no cap grant, no reply.

var (
	// ErrMDSPeerDenied is the cause recorded for a peer an Authorize hook
	// refused, or every peer of a type whose hook is not set.
	ErrMDSPeerDenied = errors.New("ceph: MDS messenger peer not authorized")
	// ErrMDSSessionLimit refuses a session beyond MaxPeers, MaxClients or
	// MaxCommandPeers, or beyond their pending bounds.
	ErrMDSSessionLimit = errors.New("ceph: MDS messenger session limit reached")
	// ErrMDSMarkedDown ends the sessions MarkDown closed.
	ErrMDSMarkedDown = errors.New("ceph: MDS messenger address vector marked down")
	// ErrMDSMessengerRenamed ends the MDS-peer sessions a messenger-name
	// change closed.
	ErrMDSMessengerRenamed = errors.New("ceph: MDS messenger name changed")
)

// MDSMessengerOptions configures MDSDaemon.Serve.
type MDSMessengerOptions struct {
	// Listener is the consumer's bound socket at one of the daemon's
	// Addresses; the messenger owns it and Close closes it.
	Listener       net.Listener
	ConnectionMode messenger.ConnectionMode
	// AuthorizePeer admits MDS peers, dialed or accepted; AuthorizeClient
	// CLIENTs; AuthorizeCommand MGR command peers. Each runs on the
	// handshake's goroutine (or DialPeer's) with a context ending with it;
	// a nil hook refuses every peer of its type. A stock MDS refuses a
	// ticket with empty or unparsable caps; the caps grammar is the
	// consumer's.
	AuthorizePeer    func(context.Context, MDSPeerIdentity) error
	AuthorizeClient  func(context.Context, MDSClientIdentity) error
	AuthorizeCommand func(context.Context, presence.PeerIdentity) error
	// MaxHandshakes (default 16, at most 1024) bounds concurrent accepted
	// handshakes; a connection beyond it is closed at once.
	// HandshakeTimeout (default 10 s) bounds one handshake and one frame
	// write.
	MaxHandshakes    int
	HandshakeTimeout time.Duration
	// Open sessions and those not yet returned by AcceptPeer, AcceptClient
	// or AcceptCommand: MaxPeers (default 256, at most 65536) and
	// MaxPendingPeers (default min(16, MaxPeers)), MaxClients (default 1024,
	// at most 65536) and MaxPendingClients (default min(64, MaxClients)),
	// MaxCommandPeers (default 64, at most 65536) and MaxPendingCommandPeers
	// (default min(16, MaxCommandPeers)). A peer beyond them is refused
	// before SERVER_IDENT.
	MaxPeers, MaxPendingPeers               int
	MaxClients, MaxPendingClients           int
	MaxCommandPeers, MaxPendingCommandPeers int
	// Per session: MaxBufferedMessages (default 64, at most 4096) and
	// MaxBufferedBytes bound undelivered inbound messages. Each counts its
	// segments plus 64 bytes. MaxBufferedBytes defaults to MaxFrameSize and
	// is 1 KiB to 1 GiB; it refuses a message only behind undelivered ones,
	// so one largest message is always deliverable. A refused message ends
	// its session. MaxQueuedMessages (default 1024, at most 65536) bounds an
	// MDS-peer's or CLIENT's queued and unacknowledged ones.
	MaxBufferedMessages, MaxBufferedBytes, MaxQueuedMessages int
	// Keepalive and frame limits default to the daemon's; MaxFrameSize is
	// 1 KiB to 1 GiB, and frames before a session is established are
	// bounded to 64 KiB.
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	// ClientContentFeatures adds policy.MDSClientContentFeatures
	// (DIRLAYOUTHASH, CREATEPOOLID, REPLY_CREATE_INODE, MDS_INLINE_DATA,
	// MDS_QUOTA and FS_FILE_LAYOUT_V2) to what CLIENTs are advertised. Each
	// changes only content the consumer writes (reply traces, capability
	// state, create replies) or honours (a create's layout pool); setting it
	// is the consumer's claim that it writes and honours them in the forms
	// those bits select. The repository's own CephFS client requires all
	// six of an MDS.
	ClientContentFeatures bool
}

// MDSMessengerRefusal records one accepted connection that did not begin
// or continue a session. It carries no key material.
type MDSMessengerRefusal = presence.ListenerRefusal

// MDSMessengerState is a local snapshot.
type MDSMessengerState struct {
	Closed     bool
	Err        error
	Bound      net.Addr
	Advertised []presence.ManagerAddress
	Handshakes int
	// Open and pending sessions by kind.
	Peers, PendingPeers               int
	Clients, PendingClients           int
	CommandPeers, PendingCommandPeers int
	// Accepted counts lossless sessions an accepted connection began,
	// Continued accepted connections that continued an existing one.
	// Command peers count in the command listener's state only.
	Accepted, Continued uint64
	Refused, Failed     uint64
	Recent              []MDSMessengerRefusal
}

// mdsSlots bounds one kind of session: open (published) and pending ones,
// and the slots handshakes and dials past authorization hold. Reservations
// are kept per link key (messenger.LinkKey): every caller converging on one
// peer's link shares that peer's one slot.
type mdsSlots struct {
	max, maxPending int
	reserved        map[ceph.Address]int
}

// MDSMessenger is this daemon's MDS messenger. Its methods are safe for
// concurrent use; the daemon's Close or failure closes it.
type MDSMessenger struct {
	daemon    *MDSDaemon
	options   MDSMessengerOptions
	addresses []ceph.Address
	peerLinks *messenger.Lossless
	clients   *messenger.Lossless
	commands  *presence.CommandListener
	policy    messenger.AcceptPolicy
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	// recordMu guards reconnect, the MDS CephFS features each CLIENT
	// session's consumer last sent in an MClientSession OPEN. It is taken
	// with a link's lock held (DecodeSession) and nothing is called under
	// it.
	recordMu  sync.Mutex
	reconnect map[*messenger.Link]mdsReconnectRecord

	mu             sync.Mutex
	changed        chan struct{}
	closed         bool
	failure        error
	handshakes     int
	peerSlots      mdsSlots
	clientSlots    mdsSlots
	peers          map[*messenger.Link]*MDSPeer
	pendingPeers   []*MDSPeer
	sessions       map[*messenger.Link]*MDSClientSession
	pendingClients []*MDSClientSession
	accepted       uint64
	continued      uint64
	refused        uint64
	failed         uint64
	recent         []MDSMessengerRefusal

	acceptor presence.Acceptor
}

// Serve starts the daemon's MDS messenger on options.Listener (see the
// package section above). A daemon serves at most one messenger at a time;
// a second Serve while one is open is refused. Closing the daemon closes
// the messenger and joins its workers.
func (m *MDSDaemon) Serve(options MDSMessengerOptions) (*MDSMessenger, error) {
	if options.Listener == nil {
		return nil, errors.New("ceph: the MDS messenger requires a bound listener")
	}
	fail := func(err error) (*MDSMessenger, error) {
		options.Listener.Close()
		return nil, err
	}
	mode := connect.Mode(options.ConnectionMode)
	if mode == 0 {
		return fail(errors.New("ceph: invalid connection mode"))
	}
	d := m.core
	if options.HandshakeTimeout == 0 {
		options.HandshakeTimeout = 10 * time.Second
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = d.Options().KeepaliveInterval
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = d.Options().KeepaliveTimeout
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = d.Options().MaxFrameSize
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return fail(errors.New("ceph: frame limit must be between 1 KiB and 1 GiB"))
	}
	if options.MaxBufferedBytes == 0 {
		options.MaxBufferedBytes = int(options.MaxFrameSize)
	}
	for _, f := range []struct {
		value      *int
		def, limit int
		name       string
	}{
		{&options.MaxHandshakes, 16, 1024, "MaxHandshakes"},
		{&options.MaxPeers, 256, 65536, "MaxPeers"}, {&options.MaxClients, 1024, 65536, "MaxClients"},
		{&options.MaxCommandPeers, 64, 65536, "MaxCommandPeers"},
		{&options.MaxBufferedMessages, 64, 4096, "MaxBufferedMessages"}, {&options.MaxQueuedMessages, 1024, 65536, "MaxQueuedMessages"},
	} {
		if *f.value == 0 {
			*f.value = f.def
		}
		if *f.value < 1 || *f.value > f.limit {
			return fail(fmt.Errorf("ceph: %s must be between 1 and %d", f.name, f.limit))
		}
	}
	for _, f := range []struct {
		value     *int
		def, open int
		name      string
	}{
		{&options.MaxPendingPeers, 16, options.MaxPeers, "MaxPendingPeers"},
		{&options.MaxPendingClients, 64, options.MaxClients, "MaxPendingClients"},
		{&options.MaxPendingCommandPeers, 16, options.MaxCommandPeers, "MaxPendingCommandPeers"},
	} {
		if *f.value == 0 {
			*f.value = min(f.def, f.open)
		}
		if *f.value < 1 || *f.value > f.open {
			return fail(fmt.Errorf("ceph: %s must be between 1 and its open-session bound", f.name))
		}
	}
	if options.MaxBufferedBytes < 1024 || options.MaxBufferedBytes > 1<<30 || options.HandshakeTimeout < 0 ||
		options.KeepaliveInterval <= 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return fail(errors.New("ceph: invalid MDS messenger bounds"))
	}
	addresses := m.role.addresses
	n := &MDSMessenger{daemon: m, options: options, addresses: addresses, changed: make(chan struct{}),
		reconnect:   make(map[*messenger.Link]mdsReconnectRecord),
		peerSlots:   mdsSlots{max: options.MaxPeers, maxPending: options.MaxPendingPeers, reserved: make(map[ceph.Address]int)},
		clientSlots: mdsSlots{max: options.MaxClients, maxPending: options.MaxPendingClients, reserved: make(map[ceph.Address]int)},
		peers:       make(map[*messenger.Link]*MDSPeer), sessions: make(map[*messenger.Link]*MDSClientSession)}
	handshakeLimit := min(64<<10, options.MaxFrameSize)
	clientSupported := policy.MDSClientFeatures
	if options.ClientContentFeatures {
		clientSupported |= policy.MDSClientContentFeatures
	}
	peerLinks, err := messenger.NewLossless(messenger.LosslessConfig{
		Self: uint8(ceph.EntityTypeMDS), PeerType: uint8(ceph.EntityTypeMDS), NameOf: m.role.nameOf, Addresses: addresses,
		Supported: policy.MDSPeerFeatures, Required: policy.MDSPeerRequiredFeatures, Mode: mode,
		HandshakeLimit: handshakeLimit, MessageLimit: options.MaxFrameSize,
		Authenticator: m.peerAuthenticator, Dial: n.dialAddress,
		HandshakeTimeout: options.HandshakeTimeout, WriteTimeout: options.HandshakeTimeout,
		KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
		MaxQueued: options.MaxQueuedMessages, MaxInboundMessages: options.MaxBufferedMessages, MaxInboundBytes: options.MaxBufferedBytes,
		NoResetCheck: true, Decode: decodeMDSPeer(options.MaxFrameSize),
	})
	if err != nil {
		return fail(err)
	}
	clients, err := messenger.NewLossless(messenger.LosslessConfig{
		Self: uint8(ceph.EntityTypeMDS), PeerType: uint8(ceph.EntityTypeClient), NameOf: m.role.nameOf, Addresses: addresses,
		Supported: clientSupported, Required: policy.MDSClientRequiredFeatures, Mode: mode,
		HandshakeLimit: handshakeLimit, MessageLimit: options.MaxFrameSize,
		HandshakeTimeout: options.HandshakeTimeout, WriteTimeout: options.HandshakeTimeout,
		KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
		MaxQueued: options.MaxQueuedMessages, MaxInboundMessages: options.MaxBufferedMessages, MaxInboundBytes: options.MaxBufferedBytes,
		ServerOnly: true, SameEntity: true, DecodeSession: n.decodeClient,
	})
	if err != nil {
		peerLinks.Close()
		return fail(err)
	}
	n.peerLinks, n.clients = peerLinks, clients
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.commands = d.CommandListener(n.ctx, presence.ListenerOptions{
		Addresses: presence.ManagerAddresses(addresses), ConnectionMode: options.ConnectionMode, Authorize: options.AuthorizeCommand,
		HandshakeTimeout: options.HandshakeTimeout, MaxPeers: options.MaxCommandPeers, MaxPendingPeers: options.MaxPendingCommandPeers,
		MaxBufferedMessages: options.MaxBufferedMessages, MaxBufferedBytes: options.MaxBufferedBytes, MaxFrameSize: options.MaxFrameSize,
		KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
	})
	n.policy = messenger.AcceptPolicy{
		Self: uint8(ceph.EntityTypeMDS), Addresses: addresses,
		Peers: map[uint8]messenger.AcceptPeerFeatures{
			uint8(ceph.EntityTypeMDS):    {Supported: policy.MDSPeerFeatures, Required: policy.MDSPeerRequiredFeatures},
			uint8(ceph.EntityTypeClient): {Supported: clientSupported, Required: policy.MDSClientRequiredFeatures},
			uint8(ceph.EntityTypeMgr):    {Supported: policy.MDSCommandMgrFeatures, Required: policy.MDSCommandMgrRequiredFeatures},
		},
		Mode: mode, Verifier: policy.ServiceVerifier(ceph.EntityTypeMDS, d.RotatingKey),
		HandshakeLimit: handshakeLimit, MessageLimit: options.MaxFrameSize,
		GlobalSeq: d.NextGlobalSeq, CheckIdentity: mdsCheckIdentity,
		Lossless: peerLinks, MoreLossless: []*messenger.Lossless{clients},
	}
	if !m.messenger.CompareAndSwap(nil, n) {
		n.cancel()
		peerLinks.Close()
		clients.Close()
		return fail(errors.New("ceph: the MDS daemon already serves a messenger"))
	}
	n.acceptor = presence.Acceptor{Start: n.start, Shutdown: n.shutdown, Close: n.Close}
	if !d.Publish(&n.acceptor) {
		m.messenger.CompareAndSwap(n, nil)
		n.cancel()
		peerLinks.Close()
		clients.Close()
		return fail(messenger.ErrClosed)
	}
	return n, nil
}

// mdsCheckIdentity binds HELLO, ticket and CLIENT_IDENT
// (AcceptPolicy.CheckIdentity): the ticket's entity type is the HELLO type;
// a CLIENT's or a MGR's CLIENT_IDENT numeric name is its ticket's global
// ID; an MDS peer's numeric name is reported unbound. A SESSION_RECONNECT
// carries no numeric name (its Target is unset); the CLIENT registry's
// SameEntity check binds it to the session it resumes.
func mdsCheckIdentity(p messenger.AcceptedPeer) error {
	if policy.PeerTicket(p.Auth).EntityType != uint32(p.PeerType) {
		return fmt.Errorf("%w: ticket entity type %d, HELLO %d", messenger.ErrPeerIdentity, policy.PeerTicket(p.Auth).EntityType, p.PeerType)
	}
	switch p.PeerType {
	case uint8(ceph.EntityTypeMDS):
		return nil
	case uint8(ceph.EntityTypeClient), uint8(ceph.EntityTypeMgr):
		if p.Target.Endpoint.IsValid() && p.PeerID != policy.PeerTicket(p.Auth).GlobalID {
			return fmt.Errorf("%w: ticket global ID %d, identification %d", messenger.ErrPeerIdentity, policy.PeerTicket(p.Auth).GlobalID, p.PeerID)
		}
		return nil
	}
	return fmt.Errorf("%w: entity type %d is not an MDS messenger peer", messenger.ErrPeerIdentity, p.PeerType)
}

func (m *MDSDaemon) peerAuthenticator() (messenger.Authenticator, error) {
	a, err := m.ticket().Authorizer(ceph.EntityTypeMDS)
	if err != nil {
		return nil, err
	}
	return policy.MDSRoleAuth{Authorizer: a}, nil
}

func (n *MDSMessenger) dialAddress(ctx context.Context, a ceph.Address) (net.Conn, error) {
	return n.daemon.core.Options().DialContext(ctx, "tcp", connect.DialAddress(a))
}

func (n *MDSMessenger) signal() { close(n.changed); n.changed = make(chan struct{}) } // mu held

func (n *MDSMessenger) record(r MDSMessengerRefusal) { // mu held
	if r.Refused {
		n.refused++
	} else {
		n.failed++
	}
	r.Sequence = n.refused + n.failed
	n.recent = append(n.recent, r)
	if len(n.recent) > presence.MaxRecentRefusals {
		n.recent = slices.Delete(n.recent, 0, len(n.recent)-presence.MaxRecentRefusals)
	}
	n.signal()
}

// start launches the accept worker (Acceptor; daemon lock held).
func (n *MDSMessenger) start() {
	n.wg.Add(1)
	go n.serve()
}

// shutdown ends the messenger without blocking (Acceptor).
func (n *MDSMessenger) shutdown(cause error) {
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		if n.failure == nil && cause != nil && !errors.Is(cause, messenger.ErrClosed) {
			n.failure = cause
		}
	}
	n.signal()
	n.mu.Unlock()
	n.cancel()
	n.options.Listener.Close()
	n.commands.Shutdown(cause)
	// Lossless.Close joins its workers; its links end with messenger.ErrClosed.
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.peerLinks.Close()
		n.clients.Close()
	}()
}

// Close is idempotent: it closes the listener, every handshake, dial and
// session (queued messages finish as not sent, written ones as uncertain)
// and joins their workers and any Authorize call in progress.
func (n *MDSMessenger) Close() error {
	n.shutdown(messenger.ErrClosed)
	n.wg.Wait()
	n.commands.Join()
	n.daemon.core.Remove(&n.acceptor)
	n.daemon.messenger.CompareAndSwap(n, nil)
	return nil
}

func (n *MDSMessenger) serve() {
	defer n.wg.Done()
	for {
		conn, err := n.options.Listener.Accept()
		if err != nil {
			n.mu.Lock()
			if !n.closed && n.failure == nil {
				n.failure = err
			}
			n.signal()
			n.mu.Unlock()
			n.commands.Shutdown(err)
			return
		}
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			conn.Close()
			return
		}
		if n.handshakes >= n.options.MaxHandshakes {
			n.record(MDSMessengerRefusal{Time: time.Now(), Remote: presence.RemoteOf(conn), Stage: "admission", Refused: true, Reason: "too many concurrent handshakes"})
			n.mu.Unlock()
			conn.Close()
			continue
		}
		n.handshakes++
		n.wg.Add(1)
		n.mu.Unlock()
		go n.handshake(conn)
	}
}

// reserveLocked takes the slot of s for the peer whose link key is key, a
// session that may begin (mu held): pending for an accepted one. Callers
// for a key already holding a slot share it.
func (n *MDSMessenger) reserveLocked(s *mdsSlots, open, pending int, accepted bool, key ceph.Address) error {
	if n.closed {
		return messenger.ErrClosed
	}
	if s.reserved[key] == 0 {
		if err := s.full(open, pending, accepted, key); err != nil {
			return err
		}
	}
	s.reserved[key]++
	return nil
}

// release returns one reservation of key (mu held).
func (s *mdsSlots) release(key ceph.Address) {
	if s.reserved[key]--; s.reserved[key] <= 0 {
		delete(s.reserved, key)
	}
}

// full refuses the session whose link key is key beyond the bounds of s,
// given the open and pending ones and the slots reserved for other keys
// (mu held): reservations of key itself are that peer's own slot. A
// session published without a slot (its address vector had a live session
// when it was authorized or dialed, and that session ended before this one
// was published) is checked again at publication.
func (s *mdsSlots) full(open, pending int, accepted bool, key ceph.Address) error {
	others := len(s.reserved)
	if s.reserved[key] > 0 {
		others--
	}
	if open+others >= s.max {
		return ErrMDSSessionLimit
	}
	if accepted && pending+others >= s.maxPending {
		return fmt.Errorf("%w: pending sessions", ErrMDSSessionLimit)
	}
	return nil
}

func (n *MDSMessenger) handshake(conn net.Conn) {
	defer n.wg.Done()
	remote := presence.RemoteOf(conn)
	policy := n.policy
	policy.ServerID, policy.ServerEpoch = n.daemon.role.nameOf()
	var peerReserved, clientReserved, commandReserved bool
	var key ceph.Address
	policy.Authorize = func(ctx context.Context, peer messenger.AcceptedPeer) error {
		switch peer.PeerType {
		case uint8(ceph.EntityTypeMgr):
			return n.commands.Authorize(ctx, peer, policy.ServerID, &commandReserved)
		case uint8(ceph.EntityTypeMDS):
			if !n.peerLinks.Live(peer.Addresses) {
				key = messenger.LinkKey(peer.Addresses)
				n.mu.Lock()
				err := n.reserveLocked(&n.peerSlots, len(n.peers), len(n.pendingPeers), true, key)
				peerReserved = err == nil
				n.mu.Unlock()
				if err != nil {
					return err
				}
			}
			if n.options.AuthorizePeer == nil {
				return ErrMDSPeerDenied
			}
			if err := n.options.AuthorizePeer(ctx, n.acceptedPeerIdentity(peer, remote)); err != nil {
				return fmt.Errorf("%w: %w", ErrMDSPeerDenied, err)
			}
			return nil
		default:
			if !n.clients.Live(peer.Addresses) {
				key = messenger.LinkKey(peer.Addresses)
				n.mu.Lock()
				err := n.reserveLocked(&n.clientSlots, len(n.sessions), len(n.pendingClients), true, key)
				clientReserved = err == nil
				n.mu.Unlock()
				if err != nil {
					return err
				}
			}
			if n.options.AuthorizeClient == nil {
				return ErrMDSPeerDenied
			}
			if err := n.options.AuthorizeClient(ctx, n.acceptedClientIdentity(peer, remote)); err != nil {
				return fmt.Errorf("%w: %w", ErrMDSPeerDenied, err)
			}
			return nil
		}
	}
	transport, peer, err := messenger.Accept(n.ctx, conn, policy, n.options.HandshakeTimeout)
	if commandReserved || (err == nil && peer.Link == nil) {
		// A MGR command peer: published, or refused, by the command listener.
		err = n.commands.Finish(transport, peer, policy.ServerID, remote, commandReserved, err)
		n.mu.Lock()
		defer n.mu.Unlock()
		n.handshakes--
		if err != nil {
			n.record(presence.AcceptRefusal(remote, peer, err))
		} else {
			n.signal()
		}
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handshakes--
	if peerReserved {
		n.peerSlots.release(key)
	}
	if clientReserved {
		n.clientSlots.release(key)
	}
	if err == nil && peer.Published && n.closed {
		peer.Link.Close()
		err = &messenger.AcceptError{Stage: "admission", Err: messenger.ErrClosed}
	}
	// A session that presented an earlier messenger name (one renamed
	// while this handshake ran) is not published or continued.
	if err == nil && peer.PeerType == uint8(ceph.EntityTypeMDS) && peer.Link.Identity().NameEpoch != n.daemon.role.naming.Load().epoch {
		peer.Link.CloseWith(ErrMDSMessengerRenamed)
		err = &messenger.AcceptError{Stage: "admission", Err: ErrMDSMessengerRenamed}
	}
	if err == nil && peer.Published && !peerReserved && !clientReserved {
		var full error
		if peer.PeerType == uint8(ceph.EntityTypeMDS) && n.peers[peer.Link] == nil {
			full = n.peerSlots.full(len(n.peers), len(n.pendingPeers), true, messenger.LinkKey(peer.Addresses))
		} else if peer.PeerType != uint8(ceph.EntityTypeMDS) {
			full = n.clientSlots.full(len(n.sessions), len(n.pendingClients), true, messenger.LinkKey(peer.Addresses))
		}
		if full != nil {
			peer.Link.Close()
			err = &messenger.AcceptError{Stage: "admission", Refused: true, Err: full}
		}
	}
	if err != nil {
		n.record(presence.AcceptRefusal(remote, peer, err))
		return
	}
	if !peer.Published {
		n.continued++
		n.signal()
		return
	}
	if adopted := n.peers[peer.Link]; adopted != nil {
		// A concurrent DialPeer adopted the link this handshake installed
		// before it got here: AcceptPeer returns that same peer too, as
		// one an accepted connection began, while MaxPendingPeers has
		// room; otherwise only its DialPeer callers hold it, as for a
		// continuation.
		if len(n.pendingPeers) < n.options.MaxPendingPeers {
			n.pendingPeers = append(n.pendingPeers, adopted)
			n.accepted++
		} else {
			n.continued++
		}
		n.signal()
		return
	}
	if peer.PeerType == uint8(ceph.EntityTypeMDS) {
		n.pendingPeers = append(n.pendingPeers, n.adoptPeerLocked(peer.Link))
	} else {
		n.pendingClients = append(n.pendingClients, n.adoptClientLocked(peer.Link))
	}
	n.accepted++
	n.signal()
}

// adoptPeerLocked publishes an MDS-peer link and removes it once it ends
// (mu held).
func (n *MDSMessenger) adoptPeerLocked(l *messenger.Link) *MDSPeer {
	p := &MDSPeer{messenger: n, link: l}
	n.peers[l] = p
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		<-l.Done()
		n.mu.Lock()
		if n.peers[l] == p {
			delete(n.peers, l)
		}
		n.signal()
		n.mu.Unlock()
	}()
	return p
}

// adoptClientLocked publishes a CLIENT link and removes it, with its
// reconnect record, once it ends (mu held).
func (n *MDSMessenger) adoptClientLocked(l *messenger.Link) *MDSClientSession {
	s := &MDSClientSession{messenger: n, link: l}
	n.sessions[l] = s
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		<-l.Done()
		n.recordMu.Lock()
		delete(n.reconnect, l)
		n.recordMu.Unlock()
		n.mu.Lock()
		if n.sessions[l] == s {
			delete(n.sessions, l)
		}
		n.signal()
		n.mu.Unlock()
	}()
	return s
}

// checkPeerAddresses admits an MDS's address vector as an MDSMap publishes
// it: 1 to 16 entries, one of them a msgr2 address with a specific IP and a
// nonzero port.
func checkPeerAddresses(addresses []presence.ManagerAddress) error {
	if len(addresses) == 0 || len(addresses) > 16 {
		return errors.New("ceph: an MDS address vector needs 1 to 16 addresses")
	}
	if !slices.ContainsFunc(addresses, func(a presence.ManagerAddress) bool {
		return a.Type == 2 && a.Endpoint.IsValid() && !a.Endpoint.Addr().IsUnspecified() && a.Endpoint.Port() != 0
	}) {
		return errors.New("ceph: an MDS address vector needs a msgr2 address with a specific IP and a nonzero port")
	}
	return nil
}

// DialPeer returns the MDS-peer session with the MDS whose address vector
// is addresses (its MDSMap addrs), establishing one first when none exists:
// one connection attempt, whose failure is returned and leaves no peer. A
// session this call establishes is admitted by AuthorizePeer (Generation 0,
// Dialed set) before it is used; a refusal, or no hook, closes it and is
// returned wrapping ErrMDSPeerDenied. A session that presented a messenger
// name changed meanwhile (even back again) is closed and
// ErrMDSMessengerRenamed returned. An
// existing peer, dialed or accepted, is returned as it is. ctx bounds only
// this call.
func (n *MDSMessenger) DialPeer(ctx context.Context, addresses []presence.ManagerAddress) (*MDSPeer, error) {
	if err := checkPeerAddresses(addresses); err != nil {
		return nil, err
	}
	target := presence.WireAddresses(addresses)
	key := messenger.LinkKey(target)
	reserved := false
	if !n.peerLinks.Live(target) {
		n.mu.Lock()
		err := n.reserveLocked(&n.peerSlots, len(n.peers), len(n.pendingPeers), false, key)
		n.mu.Unlock()
		if err != nil {
			return nil, err
		}
		reserved = true
	}
	l, err := n.peerLinks.Dial(ctx, target, func(ctx context.Context, id messenger.LinkIdentity) error {
		if n.options.AuthorizePeer == nil {
			return ErrMDSPeerDenied
		}
		identity := n.peerIdentity(id)
		identity.Generation = 0
		if err := n.options.AuthorizePeer(ctx, identity); err != nil {
			return fmt.Errorf("%w: %w", ErrMDSPeerDenied, err)
		}
		return nil
	})
	n.mu.Lock()
	defer n.mu.Unlock()
	if reserved {
		n.peerSlots.release(key)
	}
	if err != nil {
		return nil, err
	}
	if n.closed {
		l.Close()
		return nil, messenger.ErrClosed
	}
	// A session that presented an earlier messenger name (one renamed
	// while it was established) is not returned or kept.
	if l.Identity().NameEpoch != n.daemon.role.naming.Load().epoch {
		l.CloseWith(ErrMDSMessengerRenamed)
		return nil, ErrMDSMessengerRenamed
	}
	if p := n.peers[l]; p != nil {
		return p, nil
	}
	// A dialed session published without a slot is checked now; an
	// accepted one not yet published holds its handshake's slot.
	// Reservations of concurrent callers for this same peer are its own
	// slot.
	if !reserved && l.Identity().Dialed {
		if err := n.peerSlots.full(len(n.peers), len(n.pendingPeers), false, key); err != nil {
			l.Close()
			return nil, err
		}
	}
	return n.adoptPeerLocked(l), nil
}

// MarkDown ends the MDS-peer and CLIENT sessions whose address vector is
// addresses with ErrMDSMarkedDown: their queued messages finish as not
// sent and their written ones as uncertain, and a later connection from or
// to that vector begins a new session. It reports whether an open session
// was closed. MGR command sessions are lossy and are not affected.
func (n *MDSMessenger) MarkDown(addresses []presence.ManagerAddress) bool {
	target := presence.WireAddresses(addresses)
	peer := n.peerLinks.MarkDown(target, ErrMDSMarkedDown)
	client := n.clients.MarkDown(target, ErrMDSMarkedDown)
	return peer || client
}

// mdsRenameHook, when set (tests only), runs as renamed begins.
var mdsRenameHook func()

// renamed closes every published MDS-peer session that presented a name
// of an earlier epoch than the current one, after a messenger-name change
// (the name and its epoch are stored first). A session still being established is checked when
// DialPeer or the accepting handshake publishes it, under the same mu.
func (n *MDSMessenger) renamed() {
	if mdsRenameHook != nil {
		mdsRenameHook()
	}
	n.mu.Lock()
	// The current epoch, read under the lock of the publication checks: a
	// delayed callback of an earlier rename closes nothing published
	// under a newer name.
	epoch := n.daemon.role.naming.Load().epoch
	links := make([]*messenger.Link, 0, len(n.peers))
	for l := range n.peers {
		if l.Identity().NameEpoch != epoch {
			links = append(links, l)
		}
	}
	n.mu.Unlock()
	for _, l := range links {
		l.CloseWith(ErrMDSMessengerRenamed)
	}
}

// popPending returns the oldest entry of the queue *q, waiting under ctx;
// a canceled wait consumes nothing.
func popPending[T any](n *MDSMessenger, ctx context.Context, q *[]T) (T, error) {
	var zero T
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		done := ctx.Done()
		n.mu.Lock()
		if daemon.Signaled(done) {
			n.mu.Unlock()
			return zero, ctx.Err()
		}
		if len(*q) > 0 {
			v := (*q)[0]
			(*q)[0] = zero
			*q = (*q)[1:]
			n.signal()
			n.mu.Unlock()
			return v, nil
		}
		err, changed := n.terminalLocked(), n.changed
		n.mu.Unlock()
		if err != nil {
			return zero, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
}

// AcceptPeer returns the next MDS-peer session an accepted connection
// began, in order, including one a concurrent DialPeer for that peer
// already returned (unless MaxPendingPeers was full: it then counts as
// continued). A connection that continued an existing session publishes
// nothing. ctx bounds only this wait; a canceled wait consumes
// nothing.
func (n *MDSMessenger) AcceptPeer(ctx context.Context) (*MDSPeer, error) {
	return popPending(n, ctx, &n.pendingPeers)
}

// AcceptClient returns the next CLIENT session an accepted connection
// began, as AcceptPeer does.
func (n *MDSMessenger) AcceptClient(ctx context.Context) (*MDSClientSession, error) {
	return popPending(n, ctx, &n.pendingClients)
}

// AcceptCommand returns the next MGR command session, as Listener.Accept
// does: a lossy session on which only MCommand is decoded
// (InboundMessage.Command) and PeerCommand.Reply answers it; its
// MgrGlobalID is this daemon's messenger name at the handshake.
func (n *MDSMessenger) AcceptCommand(ctx context.Context) (*presence.Peer, error) {
	return n.commands.Accept(ctx)
}

func (n *MDSMessenger) terminalLocked() error {
	if n.failure != nil {
		return n.failure
	}
	if n.closed {
		return messenger.ErrClosed
	}
	return nil
}

// NextRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, blocking under ctx for one. Only the latest 32
// records are kept.
func (n *MDSMessenger) NextRefusal(ctx context.Context, after uint64) (MDSMessengerRefusal, error) {
	for {
		n.mu.Lock()
		for _, r := range n.recent {
			if r.Sequence > after {
				n.mu.Unlock()
				return r, nil
			}
		}
		err, changed := n.terminalLocked(), n.changed
		n.mu.Unlock()
		if err != nil {
			return MDSMessengerRefusal{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return MDSMessengerRefusal{}, ctx.Err()
		}
	}
}

// State returns a local snapshot.
func (n *MDSMessenger) State() MDSMessengerState {
	commands := n.commands.State()
	n.mu.Lock()
	defer n.mu.Unlock()
	return MDSMessengerState{
		Closed: n.closed, Err: n.failure, Bound: n.options.Listener.Addr(), Advertised: presence.ManagerAddresses(n.addresses),
		Handshakes: n.handshakes, Peers: len(n.peers), PendingPeers: len(n.pendingPeers),
		Clients: len(n.sessions), PendingClients: len(n.pendingClients),
		CommandPeers: commands.Peers, PendingCommandPeers: commands.Pending,
		Accepted: n.accepted, Continued: n.continued, Refused: n.refused, Failed: n.failed, Recent: slices.Clone(n.recent),
	}
}

// MDSLinkState is a local snapshot of an MDS-peer or CLIENT session.
type MDSLinkState struct {
	Closed, Ready bool
	Err           error
	Generation    uint64
	// Resumes counts resumptions (RECONNECT_OK), Resets session resets.
	Resumes, Resets uint64
	// Queued and Unacked are the messages not yet written and those
	// written and not acknowledged.
	Queued, Unacked int
	InSeq, OutSeq   uint64
}

func linkState(l *messenger.Link) MDSLinkState {
	s := l.State()
	return MDSLinkState{
		Closed: s.Closed, Ready: s.Ready, Err: s.Err, Generation: s.Identity.Generation, Resumes: s.Resumes, Resets: s.Resets,
		Queued: s.Queued, Unacked: s.Unacked, InSeq: s.InSeq, OutSeq: s.OutSeq,
	}
}

// mdsLinkExpired is the error of Next on an ended MDS-peer or CLIENT
// session.
func mdsLinkExpired(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return err
	}
	return mdsPeerExpired(err)
}

// MDSSendState is a send's outcome so far.
type MDSSendState uint8

const (
	// MDSSendQueued: not yet written.
	MDSSendQueued = MDSSendState(messenger.SendQueued)
	// MDSSendWritten: written at least once, not acknowledged.
	MDSSendWritten = MDSSendState(messenger.SendWritten)
	// MDSSendAcknowledged: a msgr2 ACK of the peer covered it (final).
	MDSSendAcknowledged = MDSSendState(messenger.SendAcknowledged)
	// MDSSendNotSent: discarded before any write (final).
	MDSSendNotSent = MDSSendState(messenger.SendNotSent)
	// MDSSendUncertain: written, then discarded unacknowledged by a full
	// session reset, MarkDown or Close (final).
	MDSSendUncertain = MDSSendState(messenger.SendUncertain)
)

// MDSSend is one queued message's handle on an MDS-peer or CLIENT session.
// Acknowledged means the messenger of the peer instance holding the session
// received it, not that the peer processed it.
type MDSSend struct {
	outbound *messenger.Outbound
}

// Generation is the session generation the message was sent for.
func (s *MDSSend) Generation() uint64 { return s.outbound.Generation() }

// State returns the outcome so far and, once final and not acknowledged,
// its cause.
func (s *MDSSend) State() (MDSSendState, error) {
	state, err := s.outbound.State()
	return MDSSendState(state), err
}

// Done is closed once the outcome is final.
func (s *MDSSend) Done() <-chan struct{} { return s.outbound.Done() }

// Result returns nil once acknowledged, an error wrapping messenger.ErrNotSent when
// discarded before any write, or an *messenger.OutcomeUnknownError when written and
// then discarded. ctx bounds only this call.
func (s *MDSSend) Result(ctx context.Context) error { return s.outbound.Result(ctx) }

// WrittenIn returns the generations the message was written in, in order,
// at most 32; more counts later ones. A write in a generation other than
// AcknowledgedIn stays uncertain: that session's peer instance may have
// received it.
func (s *MDSSend) WrittenIn() (generations []uint64, more uint64) { return s.outbound.WrittenIn() }

// AcknowledgedIn is the generation whose peer acknowledged the message,
// zero unless the outcome is MDSSendAcknowledged.
func (s *MDSSend) AcknowledgedIn() uint64 { return s.outbound.AcknowledgedIn() }

// sendLink queues data on l for generation, refused before any write as
// messenger.Link.Send refuses it.
func sendLink(ctx context.Context, l *messenger.Link, generation uint64, data message.Message) (*MDSSend, error) {
	o, err := l.Send(ctx, generation, data)
	if err != nil {
		return nil, err
	}
	return &MDSSend{outbound: o}, nil
}

// identityCaps is a verified ticket's caps.
func identityCaps(t cephx.PeerTicket) presence.PeerCaps {
	return presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps}
}
