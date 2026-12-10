package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// OSD role cluster sessions (internal/osdrole, "Part 2: peering and
// replication", and "Cluster-session reset, restart and resumption"). A
// stock OSD's ms_cluster serves and dials OSD peers at their cluster
// addresses under lossless_peer(osd_required) (not lossy, not server,
// standby, no reset check, ceph/ceph/blob/v20.2.4/src/ceph_osd.cc), and
// either side may dial (OSDService::get_con_osd_cluster in
// ceph/ceph/blob/v20.2.4/src/osd/OSD.cc). OSDDaemon.Cluster serves that
// messenger for this daemon on the shared lossless session code
// (messenger lossless.go with NoResetCheck): one OSDClusterPeer per
// peer cluster address, which outlives its transports.
//
// Session policy, as native: a transport fault requeues what the peer did
// not acknowledge and resumes with SESSION_RECONNECT, the receiver
// discarding sequences it already has; a peer without the session (one
// that restarted) answers with a full SESSION_RESET, which discards the
// queued and written messages; a reconnect whose client cookie differs is
// answered with a partial SESSION_RESET, and a peer that identifies with a
// new client cookie (it restarted) continues the existing session: in both
// cases the queued and written unacknowledged messages are kept and written
// in the new session. A connection race between two OSDs is decided by
// their msgr2 addresses (WAIT to the loser).
//
// Identity. A dialed session presents HELLO type OSD, CLIENT_IDENT numeric
// name <id> and Options.Addresses, with an OSD service authorizer built
// from the daemon's ticket; the peer proves the OSD service secret by its
// reply, which does not authenticate which OSD it is, so a dialed peer's
// identity has no entity and its presented ID is not bound. An accepted
// session verifies the peer's OSD service authorizer against the daemon's
// rotating OSD secrets by exact secret ID and reports the ticket's entity,
// global ID and caps, the presented numeric name marked unauthenticated
// and IdentityBound (the ticket is osd.<PeerID>). The consumer's Authorize
// admits every session that begins on a new peer address, dialed or
// accepted (Generation 0); a CLIENT_IDENT that continues an existing peer
// (a restarted peer instance among them) is authorized again but not
// published, and its new identity is the peer's Identity.
//
// Generations (Decision (generation)). A peer's generation starts at 1 and
// increases with every session established by CLIENT_IDENT and SERVER_IDENT:
// after a full reset, after a partial reset and after a peer restart. A
// resumption keeps it. An accepted generation reports PeerRestarted when the
// peer identified with a client cookie different from the session it
// replaced. Nothing else is attributed: the envelope has no peer cookie, so
// a delivered message carries no proof of which instance of this OSD its
// sender addressed, and stock code applies its epoch checks at the PG layer
// (PG::can_discard_replica_op, PG::old_peering_msg in
// ceph/ceph/blob/v20.2.4/src/osd/PG.cc). The consumer applies them here.
//
// Send outcomes (Decision (send outcomes)). Send and every reply name the
// generation they are for and are refused before any write, wrapping
// messenger.ErrNotSent, when it is no longer current, when the frame (the 41-byte
// header and every segment) exceeds MaxFrameSize, when MaxQueuedMessages
// are queued or unacknowledged, or once the peer is closed. A queued message
// is never withdrawn. Its OSDClusterSend is acknowledged when a peer's msgr2
// ACK covers its sequence: the messenger of the peer instance holding the
// session received it, not that its PG processed or persisted it. A
// resumption writes it again (deduplicated by sequence); a full reset
// finishes a never-written message as not sent and a written one as
// uncertain (messenger.OutcomeUnknownError); a partial reset or peer restart carries
// it under the same handle into the next generation, and a write in an
// earlier generation stays uncertain even when a later one is
// acknowledged: WrittenIn lists every generation it was written in and
// AcknowledgedIn the one that acknowledged it.
//
// Inbound (Decision (bounds)). Messages are delivered in arrival order per
// peer with their generation and header, owned copies of their three
// segments, and, for the peering and replication messages of part 2, their
// decoded identity (osd_cluster_messages.go). Every frame is bounded by
// MaxFrameSize before allocation and the undelivered messages of a peer by
// MaxBufferedMessages and MaxBufferedBytes; overflow ends the peer with an
// error wrapping messenger.ErrLimitExceeded. A part-2 message whose decoder refuses it
// (a version the pinned encoder does not write, a malformed or oversized
// structure) is not acknowledged and ends the peer with an error wrapping
// ErrMalformedMessage. Other types (map shares, and the recovery and scrub
// messages of parts 3 and 5) are delivered raw.
//
// The library applies no stock dispatch guard (epoch, PG reset, caps,
// up-set or fsid checks) and sends nothing on its own: no reply, map share,
// lease ack or notify.

// ErrOSDClusterPeerLimit refuses a new cluster peer beyond MaxPeers.
var ErrOSDClusterPeerLimit = errors.New("ceph: OSD cluster peer limit reached")

// OSDClusterOptions configures OSDDaemon.Cluster.
type OSDClusterOptions struct {
	// Listener, when set, is the consumer's bound cluster socket; the
	// cluster owns it and accepts on it. Without it the cluster only
	// dials.
	Listener net.Listener
	// Addresses is this OSD's cluster address vector (the cluster_addrs of
	// its boot): CLIENT_IDENT and SERVER_IDENT carry it, an accepted peer's
	// CLIENT_IDENT target must belong to it, and its msgr2 entry decides
	// connection races. It needs a msgr2 entry.
	Addresses      []OSDAddress
	ConnectionMode messenger.ConnectionMode
	// Authorize admits or refuses each session that begins on a new peer
	// address, dialed or accepted, and each CLIENT_IDENT that continues one
	// (deny by default). A stock OSD refuses a ticket with empty or
	// unparsable caps (OSD::ms_handle_fast_authentication); the caps grammar
	// is the consumer's.
	Authorize func(context.Context, OSDClusterIdentity) error
	// MaxHandshakes (default 16) bounds concurrent accepted handshakes,
	// MaxPeers (default 256) open peers, MaxPendingPeers (default
	// min(16, MaxPeers)) accepted peers not yet returned by Accept.
	MaxHandshakes, MaxPeers, MaxPendingPeers int
	// Per peer: MaxBufferedMessages (default 64) and MaxBufferedBytes
	// bound undelivered inbound messages, MaxQueuedMessages (default
	// 1024) queued and unacknowledged ones. Each inbound message counts
	// its segments plus 64 bytes; MaxBufferedBytes defaults to
	// MaxFrameSize and refuses a message only behind undelivered ones, so
	// one maximum frame is always deliverable.
	MaxBufferedMessages, MaxBufferedBytes, MaxQueuedMessages int
	// HandshakeTimeout (default 10s) bounds one handshake and one frame
	// write; keepalive and frame limits default to the daemon's.
	HandshakeTimeout  time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
}

// OSDClusterIdentity is what a cluster peer's current session established.
// It holds no key or ticket material.
type OSDClusterIdentity struct {
	// Generation numbers the peer's sessions from 1; it is 0 in Authorize.
	Generation uint64
	// Dialed reports that this OSD identified the session (CLIENT_IDENT).
	Dialed bool
	// PeerID is the peer's presented numeric name (CLIENT_IDENT or
	// SERVER_IDENT), not covered by authentication. IdentityBound reports
	// that the verified ticket is osd.<PeerID>; it is false for a dialed
	// session, whose peer proved only the OSD service secret.
	PeerID        uint64
	IdentityBound bool
	// Entity, GlobalID, SecretID, TicketExpires and Caps are the verified
	// ticket's (accepted sessions only).
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// Addresses is the peer's presented address vector.
	Addresses     []OSDAddress
	PeerGlobalSeq uint64
	Features      uint64
	// PeerRestarted: the accepted CLIENT_IDENT that began this generation
	// carried a client cookie different from the session it replaced.
	PeerRestarted  bool
	ConnectionMode messenger.ConnectionMode
	// Remote is the socket peer of an accepted connection in Authorize.
	Remote netip.AddrPort
}

func (id OSDClusterIdentity) clone() OSDClusterIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

// OSDClusterRefusal records one accepted connection that did not begin or
// continue a session. It carries no key material.
type OSDClusterRefusal = OSDListenerRefusal

// OSDClusterState is a local snapshot.
type OSDClusterState struct {
	Closed     bool
	Err        error
	Bound      net.Addr
	Advertised []OSDAddress
	Handshakes int
	Peers      int
	Pending    int
	// Accepted counts sessions accepted on a new peer address, Continued
	// accepted connections that continued an existing peer.
	Accepted, Continued uint64
	Refused, Failed     uint64
	Recent              []OSDClusterRefusal
}

// OSDCluster is this OSD's cluster messenger. Its methods are safe for
// concurrent use; the daemon's Close or failure closes it.
type OSDCluster struct {
	daemon   *OSDDaemon
	options  OSDClusterOptions
	lossless *messenger.Lossless
	policy   messenger.AcceptPolicy
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu         sync.Mutex
	changed    chan struct{}
	closed     bool
	failure    error
	handshakes int
	reserved   map[ceph.Address]int
	peers      map[*messenger.Link]*OSDClusterPeer
	pending    []*OSDClusterPeer
	accepted   uint64
	continued  uint64
	refused    uint64
	failed     uint64
	recent     []OSDClusterRefusal

	acceptor presence.Acceptor
}

// Cluster starts this OSD's cluster messenger: it accepts on
// options.Listener when set, and Dial opens sessions to peers. An accepted
// peer's authorizer verifies only once WaitRotatingKeys has returned a set
// holding its ticket's secret ID; Dial needs the daemon's OSD service
// ticket.
func (o *OSDDaemon) Cluster(options OSDClusterOptions) (*OSDCluster, error) {
	fail := func(err error) (*OSDCluster, error) {
		if options.Listener != nil {
			options.Listener.Close()
		}
		return nil, err
	}
	mode := connect.Mode(options.ConnectionMode)
	if mode == 0 {
		return fail(errors.New("ceph: invalid connection mode"))
	}
	if err := checkOSDAddresses(options.Addresses); err != nil {
		return fail(err)
	}
	if !slices.ContainsFunc(options.Addresses, func(a OSDAddress) bool { return a.Type == 2 }) {
		return fail(errors.New("ceph: an OSD cluster address vector needs a msgr2 address"))
	}
	options.Addresses = slices.Clone(options.Addresses)
	d := o.core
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
		{&options.MaxHandshakes, 16, 1024, "MaxHandshakes"}, {&options.MaxPeers, 256, 65536, "MaxPeers"},
		{&options.MaxBufferedMessages, 64, 4096, "MaxBufferedMessages"}, {&options.MaxQueuedMessages, 1024, 65536, "MaxQueuedMessages"},
	} {
		if *f.value == 0 {
			*f.value = f.def
		}
		if *f.value < 1 || *f.value > f.limit {
			return fail(fmt.Errorf("ceph: %s must be between 1 and %d", f.name, f.limit))
		}
	}
	if options.MaxPendingPeers == 0 {
		options.MaxPendingPeers = min(16, options.MaxPeers)
	}
	if options.MaxPendingPeers < 1 || options.MaxPendingPeers > options.MaxPeers {
		return fail(errors.New("ceph: MaxPendingPeers must be between 1 and MaxPeers"))
	}
	if options.MaxBufferedBytes < 1024 || options.HandshakeTimeout < 0 || options.KeepaliveInterval <= 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return fail(errors.New("ceph: invalid OSD cluster bounds"))
	}
	c := &OSDCluster{daemon: o, options: options, changed: make(chan struct{}), peers: make(map[*messenger.Link]*OSDClusterPeer), reserved: make(map[ceph.Address]int)}
	addresses := options.Addresses
	lossless, err := messenger.NewLossless(messenger.LosslessConfig{
		Self: uint8(ceph.EntityTypeOSD), PeerType: uint8(ceph.EntityTypeOSD), Name: uint64(o.id), Addresses: addresses,
		Supported: policy.OSDClusterFeatures, Required: policy.OSDClusterRequiredFeatures, Mode: mode,
		HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		Authenticator: o.clusterAuthenticator, Dial: c.dialAddress,
		HandshakeTimeout: options.HandshakeTimeout, WriteTimeout: options.HandshakeTimeout,
		KeepaliveInterval: options.KeepaliveInterval, KeepaliveTimeout: options.KeepaliveTimeout,
		MaxQueued: options.MaxQueuedMessages, MaxInboundMessages: options.MaxBufferedMessages, MaxInboundBytes: options.MaxBufferedBytes,
		NoResetCheck: true, Decode: decodeOSDCluster(options.MaxFrameSize),
	})
	if err != nil {
		return fail(err)
	}
	c.lossless = lossless
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.policy = messenger.AcceptPolicy{
		Self: uint8(ceph.EntityTypeOSD), ServerID: uint64(o.id), Addresses: addresses,
		Peers: map[uint8]messenger.AcceptPeerFeatures{uint8(ceph.EntityTypeOSD): {Supported: policy.OSDClusterFeatures, Required: policy.OSDClusterRequiredFeatures}},
		Mode:  mode, Verifier: policy.ServiceVerifier(ceph.EntityTypeOSD, o.rotatingKey),
		HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		GlobalSeq: lossless.NextGlobalSeq, CheckIdentity: policy.CheckIdentity(true), Lossless: lossless,
	}
	c.acceptor = presence.Acceptor{Start: c.start, Shutdown: c.shutdown, Close: c.Close}
	if !d.Publish(&c.acceptor) {
		c.cancel()
		lossless.Close()
		return fail(messenger.ErrClosed)
	}
	return c, nil
}

func (o *OSDDaemon) clusterAuthenticator() (messenger.Authenticator, error) {
	a, err := o.ticket().Authorizer(ceph.EntityTypeOSD)
	if err != nil {
		return nil, err
	}
	return policy.OSDRoleAuth{Authorizer: a}, nil
}

func (c *OSDCluster) dialAddress(ctx context.Context, a ceph.Address) (net.Conn, error) {
	return c.daemon.core.Options().DialContext(ctx, "tcp", connect.DialAddress(a))
}

func (c *OSDCluster) signal() { close(c.changed); c.changed = make(chan struct{}) } // mu held

func (c *OSDCluster) record(r OSDClusterRefusal) { // mu held
	if r.Refused {
		c.refused++
	} else {
		c.failed++
	}
	r.Sequence = c.refused + c.failed
	c.recent = append(c.recent, r)
	if len(c.recent) > presence.MaxRecentRefusals {
		c.recent = slices.Delete(c.recent, 0, len(c.recent)-presence.MaxRecentRefusals)
	}
	c.signal()
}

// start launches the accept worker (Acceptor; daemon lock held).
func (c *OSDCluster) start() {
	if c.options.Listener != nil {
		c.wg.Add(1)
		go c.serve()
	}
}

// shutdown ends the cluster without blocking (Acceptor).
func (c *OSDCluster) shutdown(cause error) {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		if c.failure == nil && cause != nil && !errors.Is(cause, messenger.ErrClosed) {
			c.failure = cause
		}
	}
	c.signal()
	c.mu.Unlock()
	c.cancel()
	if c.options.Listener != nil {
		c.options.Listener.Close()
	}
	// Lossless.Close joins its workers; its links end with messenger.ErrClosed.
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.lossless.Close()
	}()
}

// Close is idempotent: it closes the listener, every handshake, dial and
// peer (their queued messages finish as not sent, written ones as
// uncertain) and joins their workers.
func (c *OSDCluster) Close() error {
	c.shutdown(messenger.ErrClosed)
	c.wg.Wait()
	c.daemon.core.Remove(&c.acceptor)
	return nil
}

func (c *OSDCluster) serve() {
	defer c.wg.Done()
	for {
		conn, err := c.options.Listener.Accept()
		if err != nil {
			c.mu.Lock()
			if !c.closed && c.failure == nil {
				c.failure = err
			}
			c.signal()
			c.mu.Unlock()
			return
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			conn.Close()
			return
		}
		if c.handshakes >= c.options.MaxHandshakes {
			c.record(OSDClusterRefusal{Time: time.Now(), Remote: presence.RemoteOf(conn), Stage: "admission", Refused: true, Reason: "too many concurrent handshakes"})
			c.mu.Unlock()
			conn.Close()
			continue
		}
		c.handshakes++
		c.wg.Add(1)
		c.mu.Unlock()
		go c.handshake(conn)
	}
}

func (c *OSDCluster) acceptedIdentity(peer messenger.AcceptedPeer, remote netip.AddrPort) OSDClusterIdentity {
	t := policy.PeerTicket(peer.Auth)
	return OSDClusterIdentity{
		PeerID: peer.PeerID, IdentityBound: policy.IdentityBound(peer),
		Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID, TicketExpires: t.Expires,
		Caps:      presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps},
		Addresses: slices.Clone(peer.Addresses), PeerGlobalSeq: peer.PeerGlobalSeq, Features: peer.Features,
		ConnectionMode: connect.Mode(c.options.ConnectionMode), Remote: remote,
	}
}

// linkIdentity is a peer's current identity from its link.
func (c *OSDCluster) linkIdentity(id messenger.LinkIdentity) OSDClusterIdentity {
	out := OSDClusterIdentity{
		Generation: id.Generation, Dialed: id.Dialed, PeerID: id.PeerID,
		Addresses: slices.Clone(id.Addresses), PeerGlobalSeq: id.PeerGlobalSeq, Features: id.Features,
		PeerRestarted: id.PeerRestarted, ConnectionMode: connect.Mode(c.options.ConnectionMode),
	}
	if !id.Dialed {
		t := policy.PeerTicket(id.Auth)
		out.Entity, out.GlobalID, out.SecretID, out.TicketExpires = ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), t.GlobalID, t.SecretID, t.Expires
		out.Caps = presence.PeerCaps{AllowAll: t.AllowAll, Text: t.Caps}
		out.IdentityBound = t.EntityType == ceph.EntityTypeOSD && id.PeerID <= 1<<31-1 && t.EntityID == strconv.FormatUint(id.PeerID, 10)
	}
	return out
}

// capacityLocked reports whether the peer whose link key is key fits beside
// the open peers and the slots reserved for other peers (mu held): pending
// for an accepted one. Reservations for key itself are that peer's own
// slot, shared by every caller that converges on its one link.
func (c *OSDCluster) capacityLocked(pending bool, key ceph.Address) error {
	if c.closed {
		return messenger.ErrClosed
	}
	others := len(c.reserved)
	if c.reserved[key] > 0 {
		others--
	}
	if len(c.peers)+others >= c.options.MaxPeers {
		return ErrOSDClusterPeerLimit
	}
	if pending && len(c.pending)+others >= c.options.MaxPendingPeers {
		return fmt.Errorf("%w: pending cluster peers", ErrOSDClusterPeerLimit)
	}
	return nil
}

// reserveLocked takes the slot of a peer that may begin a new session (mu
// held); callers for a peer already holding one share it. The Live check
// that skips it is only a snapshot: whoever publishes a new link releases
// its own reservation and checks capacityLocked again under the same hold
// of mu.
func (c *OSDCluster) reserveLocked(pending bool, key ceph.Address) error {
	if c.reserved[key] == 0 {
		if err := c.capacityLocked(pending, key); err != nil {
			return err
		}
	}
	c.reserved[key]++
	return nil
}

// releaseLocked returns one reservation of key (mu held).
func (c *OSDCluster) releaseLocked(key ceph.Address) {
	if c.reserved[key]--; c.reserved[key] <= 0 {
		delete(c.reserved, key)
	}
}

func (c *OSDCluster) handshake(conn net.Conn) {
	defer c.wg.Done()
	remote := presence.RemoteOf(conn)
	accept := c.policy
	reserved := false
	var key ceph.Address
	accept.Authorize = func(ctx context.Context, peer messenger.AcceptedPeer) error {
		if err := checkOSDPeerID(peer); err != nil {
			return err
		}
		if !c.lossless.Live(peer.Addresses) {
			key = messenger.LinkKey(peer.Addresses)
			c.mu.Lock()
			err := c.reserveLocked(true, key)
			reserved = err == nil
			c.mu.Unlock()
			if err != nil {
				return err
			}
		}
		if c.options.Authorize == nil {
			return ErrOSDPeerDenied
		}
		if err := c.options.Authorize(ctx, c.acceptedIdentity(peer, remote)); err != nil {
			return fmt.Errorf("%w: %w", ErrOSDPeerDenied, err)
		}
		return nil
	}
	_, peer, err := messenger.Accept(c.ctx, conn, accept, c.options.HandshakeTimeout)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handshakes--
	if reserved {
		c.releaseLocked(key)
	}
	if err == nil && peer.Link == nil {
		err = &messenger.AcceptError{Stage: messenger.AcceptIdentification, Err: errors.New("ceph: not a lossless OSD cluster session")}
	}
	if err == nil && peer.Published && c.closed {
		peer.Link.Close()
		err = &messenger.AcceptError{Stage: "admission", Err: messenger.ErrClosed}
	}
	// A concurrent Dial for this peer may have adopted the link this
	// handshake installed before it got here: that peer is this link,
	// already counted, and is reused rather than closed.
	var adopted *OSDClusterPeer
	if err == nil && peer.Published {
		adopted = c.peers[peer.Link]
	}
	// A new link of a peer that was live when Authorize ran took no
	// reservation, and a reserved one has just released its own: either
	// way the slot is checked again before the link is published.
	if err == nil && peer.Published && adopted == nil {
		if limit := c.capacityLocked(true, messenger.LinkKey(peer.Addresses)); limit != nil {
			peer.Link.Close()
			err = &messenger.AcceptError{Stage: "admission", Refused: true, Err: limit}
		}
	}
	if err != nil {
		refusal := OSDClusterRefusal{Time: time.Now(), Remote: remote, Reason: err.Error(), Err: err}
		var accept *messenger.AcceptError
		if errors.As(err, &accept) {
			refusal.Stage, refusal.Refused, refusal.Reason = string(accept.Stage), accept.Refused, accept.Err.Error()
		}
		if policy.PeerTicket(peer.Auth).EntityID != "" {
			refusal.Entity = ceph.EntityName{Type: policy.PeerTicket(peer.Auth).EntityType, ID: policy.PeerTicket(peer.Auth).EntityID}.String()
		}
		c.record(refusal)
		return
	}
	if !peer.Published {
		c.continued++
		c.signal()
		return
	}
	if adopted != nil {
		// Accept returns it too, as a peer an accepted connection began,
		// while MaxPendingPeers has room; otherwise only its Dial callers
		// hold it, as for a continuation.
		if len(c.pending) < c.options.MaxPendingPeers {
			c.pending = append(c.pending, adopted)
			c.accepted++
		} else {
			c.continued++
		}
		c.signal()
		return
	}
	p := c.adoptLocked(peer.Link)
	c.pending = append(c.pending, p)
	c.accepted++
	c.signal()
}

// adoptLocked publishes a link as a peer and removes it once it ends (mu
// held).
func (c *OSDCluster) adoptLocked(l *messenger.Link) *OSDClusterPeer {
	p := &OSDClusterPeer{cluster: c, link: l}
	c.peers[l] = p
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		<-l.Done()
		c.mu.Lock()
		if c.peers[l] == p {
			delete(c.peers, l)
		}
		c.signal()
		c.mu.Unlock()
	}()
	return p
}

// Dial returns the peer whose cluster address vector is addresses (one of
// its OSDMap cluster_addrs, with a msgr2 entry), establishing a session
// first when none exists: one connection attempt, whose failure is
// returned and leaves no peer. A session this call establishes is admitted
// by Authorize (Generation 0, Dialed set) before it is used; a refusal, or
// no Authorize, closes it and is returned wrapping ErrOSDPeerDenied. A new
// peer beyond MaxPeers is refused with ErrOSDClusterPeerLimit, closing a
// session established meanwhile. An existing peer, dialed or accepted, is
// returned as it is. ctx bounds only this call.
func (c *OSDCluster) Dial(ctx context.Context, addresses []OSDAddress) (*OSDClusterPeer, error) {
	if err := checkOSDAddresses(addresses); err != nil {
		return nil, err
	}
	// A new peer takes a slot under MaxPeers while it is established.
	key := messenger.LinkKey(addresses)
	reserved := false
	if !c.lossless.Live(addresses) {
		c.mu.Lock()
		err := c.reserveLocked(false, key)
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
		reserved = true
	}
	l, err := c.lossless.Dial(ctx, addresses, func(ctx context.Context, id messenger.LinkIdentity) error {
		if c.options.Authorize == nil {
			return ErrOSDPeerDenied
		}
		identity := c.linkIdentity(id)
		identity.Generation = 0
		if err := c.options.Authorize(ctx, identity); err != nil {
			return fmt.Errorf("%w: %w", ErrOSDPeerDenied, err)
		}
		return nil
	})
	// The reservation is released under the same hold of mu that adopts
	// the link, so no other new peer takes the slot in between.
	c.mu.Lock()
	defer c.mu.Unlock()
	if reserved {
		c.releaseLocked(key)
	}
	if err != nil {
		return nil, err
	}
	if c.closed {
		l.Close()
		return nil, messenger.ErrClosed
	}
	if p := c.peers[l]; p != nil {
		return p, nil
	}
	// A new link: the Live snapshot may have been stale (the peer's link
	// ended and another peer took the slot meanwhile). Reservations of
	// concurrent callers for this same peer are its own slot.
	if limit := c.capacityLocked(false, key); limit != nil {
		l.Close()
		return nil, limit
	}
	return c.adoptLocked(l), nil
}

// Accept returns the next peer an accepted connection began, in order. A
// connection that continued an existing peer publishes nothing. ctx bounds
// only this wait; a canceled wait consumes nothing.
func (c *OSDCluster) Accept(ctx context.Context) (*OSDClusterPeer, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		done := ctx.Done()
		c.mu.Lock()
		if daemon.Signaled(done) {
			c.mu.Unlock()
			return nil, ctx.Err()
		}
		if len(c.pending) > 0 {
			p := c.pending[0]
			c.pending[0] = nil
			c.pending = c.pending[1:]
			c.signal()
			c.mu.Unlock()
			return p, nil
		}
		err, changed := c.terminalLocked(), c.changed
		c.mu.Unlock()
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

func (c *OSDCluster) terminalLocked() error {
	if c.failure != nil {
		return c.failure
	}
	if c.closed {
		return messenger.ErrClosed
	}
	return nil
}

// NextRefusal returns the oldest kept refusal or failure record whose
// Sequence exceeds after, blocking under ctx for one. Only the latest 32
// records are kept.
func (c *OSDCluster) NextRefusal(ctx context.Context, after uint64) (OSDClusterRefusal, error) {
	for {
		c.mu.Lock()
		for _, r := range c.recent {
			if r.Sequence > after {
				c.mu.Unlock()
				return r, nil
			}
		}
		err, changed := c.terminalLocked(), c.changed
		c.mu.Unlock()
		if err != nil {
			return OSDClusterRefusal{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return OSDClusterRefusal{}, ctx.Err()
		}
	}
}

// State returns a local snapshot.
func (c *OSDCluster) State() OSDClusterState {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := OSDClusterState{
		Closed: c.closed, Err: c.failure, Advertised: slices.Clone(c.options.Addresses), Handshakes: c.handshakes,
		Peers: len(c.peers), Pending: len(c.pending), Accepted: c.accepted, Continued: c.continued,
		Refused: c.refused, Failed: c.failed, Recent: slices.Clone(c.recent),
	}
	if c.options.Listener != nil {
		s.Bound = c.options.Listener.Addr()
	}
	return s
}

// OSDClusterPeer is the lossless cluster session with one peer OSD
// address. It outlives its transports; its methods are safe for concurrent
// use.
type OSDClusterPeer struct {
	cluster *OSDCluster
	link    *messenger.Link
}

// Identity returns the current session's identity; its slices are copies.
func (p *OSDClusterPeer) Identity() OSDClusterIdentity {
	return p.cluster.linkIdentity(p.link.Identity())
}

// OSDClusterPeerState is a local snapshot of a peer's session counters.
type OSDClusterPeerState struct {
	Closed, Ready bool
	Err           error
	Generation    uint64
	// Resumes counts resumptions (RECONNECT_OK), Resets session resets
	// (full SESSION_RESET received, or a restarted peer under a stricter
	// native condition).
	Resumes, Resets uint64
	// Queued and Unacked are the messages not yet written and those
	// written and not acknowledged.
	Queued, Unacked int
	InSeq, OutSeq   uint64
}

// State returns a local snapshot.
func (p *OSDClusterPeer) State() OSDClusterPeerState {
	s := p.link.State()
	return OSDClusterPeerState{
		Closed: s.Closed, Ready: s.Ready, Err: s.Err, Generation: s.Identity.Generation, Resumes: s.Resumes, Resets: s.Resets,
		Queued: s.Queued, Unacked: s.Unacked, InSeq: s.InSeq, OutSeq: s.OutSeq,
	}
}

// Break closes the current transport as a transport fault would; the
// session resumes as native does (standby until a message is queued, or
// reconnecting at once).
func (p *OSDClusterPeer) Break() { p.link.Break() }

// Done is closed when the peer has closed; Err is then its cause.
func (p *OSDClusterPeer) Done() <-chan struct{} { return p.link.Done() }

// Err is the peer's terminal cause, nil while it is open.
func (p *OSDClusterPeer) Err() error { return p.link.Err() }

// Close is idempotent and ends the session: queued messages finish as not
// sent and written ones as uncertain. A later Dial or accepted connection
// from the peer begins a new session.
func (p *OSDClusterPeer) Close() error {
	p.link.Close()
	return nil
}
