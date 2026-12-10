package cephmsgr

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"
	"slices"
	"sync"
	"time"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// CLIENT sessions of the MDS messenger (internal/mdsrole part 4;
// mds_messenger.go states the session policy). The client-traffic codecs
// are internal/proto/mds server_messages.go, whose comments name the pinned
// encoders, the header versions each session's features admit and what
// stays raw. A client's messages are decoded with the features its current
// session negotiated; session state, capabilities, leases, locking and
// every reply's content stay with the consumer.
//
// Reconnect version (Decision). A stock client writes MClientReconnect 5
// when the CephFS features of the MDS session it reconnects (the
// supported_features of the MClientSession OPEN it last received from that
// MDS) include MULTI_RECONNECT, and 3 otherwise (Client::send_reconnect).
// The library records the supported_features of each MClientSession OPEN
// the consumer sends, for the session generation it is sent in, before it
// is queued (and drops the record if the send is refused), and refuses, on
// receipt, a reconnect of the same generation whose header version is not
// the one they select (internal/proto/mds CheckReconnectVersion): the session
// ends with an error wrapping ErrMalformedMessage. A reconnect in any
// other generation, or before the consumer sent an OPEN, is not checked:
// after an MDS failover a stock client reconnects to the new instance with
// the features the previous instance sent it, which this session never
// saw.

// Client-traffic content at an accepting MDS (internal/proto/mds). The other
// shared types (mds.Caps, mds.Lease, mds.Snap, mds.Quota, mds.CapItem,
// mds.CapReconnect, mds.RealmReconnect, mds.Time) are those of the CLIENT side.
type (
	// MDSSessionMessage is an MClientSession payload, either direction.
	MDSSessionMessage   = mdsproto.ClientSession
	MDSServerCapAuth    = mdsproto.CapAuth
	MDSInboundReconnect = mdsproto.InboundReconnect
	MDSReclaim          = mdsproto.Reclaim
	MDSInboundRequest   = mdsproto.InboundRequest
	MDSClientRequest    = mdsproto.ClientRequest
	MDSCapRelease       = mdsproto.CapRelease
	MDSClientMetric     = mdsproto.ClientMetric
	MDSClientMetrics    = mdsproto.ClientMetrics
	MDSReplyHead        = mdsproto.ReplyHead
	MDSClientReply      = mdsproto.ClientReply
	MDSRequestForward   = mdsproto.RequestForward
	// MDSServerReclaimReply is the MClientReclaimReply an MDS sends.
	MDSServerReclaimReply = mdsproto.ReclaimReply
	// MDSClientOutbound is one message to a client: exactly one field set,
	// and a header TID only on Reply, Forward and Caps.
	MDSClientOutbound = mdsproto.ClientOutbound
)

var (
	// ErrMDSServerContent refuses client-traffic content the pinned encoder
	// could not have written; nothing was sent. A received message the
	// decoder refuses this way ends its session (ErrMalformedMessage).
	ErrMDSServerContent = mdsproto.ErrServerMessageContent
	// ErrMDSServerVersion identifies a client message whose header version
	// the session's features (or, for a reconnect, the recorded CephFS
	// features) do not select. It wraps wire.ErrVersion.
	ErrMDSServerVersion = mdsproto.ErrServerMessageVersion
)

// mdsReconnectRecord is the CephFS features of the last MClientSession
// OPEN a CLIENT session's consumer sent, with its generation.
type mdsReconnectRecord struct {
	generation uint64
	features   []byte
}

// mdsClientDecoded is a received client message's decoded form.
type mdsClientDecoded struct {
	inbound *mdsproto.ClientInbound
	command *command.MgrCommandRequest
}

// decodeClient decodes a client's message on receipt, before it is
// acknowledged (LosslessConfig.DecodeSession), with the features of the
// session it arrived in: a refusal ends the session, wrapping
// ErrMalformedMessage. MCommand is decoded as a tell command; other types
// are delivered raw (nil).
func (n *MDSMessenger) decodeClient(l *messenger.Link, id messenger.LinkIdentity, m message.Message) (any, error) {
	limit := n.options.MaxFrameSize
	if m.Type == ceph.TellCommandMessage {
		c, err := command.DecodeMgrCommandRequest(m, limit)
		if err != nil {
			return nil, malformed(err)
		}
		return &mdsClientDecoded{command: &c}, nil
	}
	in, known, err := mdsproto.DecodeClientInbound(m, id.Features, limit)
	if err != nil {
		return nil, malformed(err)
	}
	if !known {
		return nil, nil
	}
	if in.Reconnect != nil {
		n.recordMu.Lock()
		r, ok := n.reconnect[l]
		n.recordMu.Unlock()
		if ok && r.generation == id.Generation {
			if err := mdsproto.CheckReconnectVersion(in.Reconnect.Version, r.features); err != nil {
				return nil, malformed(err)
			}
		}
	}
	return &mdsClientDecoded{inbound: &in}, nil
}

// MDSClientIdentity is what a CLIENT's current session established. It
// holds no key or ticket material.
type MDSClientIdentity struct {
	// Generation numbers the session's generations from 1; it is 0 in
	// AuthorizeClient.
	Generation uint64
	// Entity (client.<id>), GlobalID, SecretID, TicketExpires and Caps are
	// the verified ticket's. The client's CLIENT_IDENT numeric name is its
	// GlobalID (checked).
	Entity        string
	GlobalID      uint64
	SecretID      uint64
	TicketExpires time.Time
	Caps          presence.PeerCaps
	// Addresses is the client's presented address vector, the key of its
	// session: a client binds no socket, so what identifies it is the
	// client instance's nonce.
	Addresses     []presence.ManagerAddress
	PeerGlobalSeq uint64
	Features      uint64
	// PeerRestarted: the CLIENT_IDENT that began this generation carried a
	// client cookie different from the session it replaced (a restarted
	// client instance at the same address vector).
	PeerRestarted  bool
	ConnectionMode messenger.ConnectionMode
	// Remote is the socket peer of an accepted connection in
	// AuthorizeClient.
	Remote netip.AddrPort
}

func (id MDSClientIdentity) clone() MDSClientIdentity {
	id.Addresses = slices.Clone(id.Addresses)
	return id
}

func (n *MDSMessenger) acceptedClientIdentity(peer messenger.AcceptedPeer, remote netip.AddrPort) MDSClientIdentity {
	t := policy.PeerTicket(peer.Auth)
	return MDSClientIdentity{
		Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID, TicketExpires: t.Expires,
		Caps: identityCaps(t), Addresses: presence.ManagerAddresses(peer.Addresses), PeerGlobalSeq: peer.PeerGlobalSeq,
		Features: peer.Features, ConnectionMode: connect.Mode(n.options.ConnectionMode), Remote: remote,
	}
}

func (n *MDSMessenger) clientIdentity(id messenger.LinkIdentity) MDSClientIdentity {
	t := policy.PeerTicket(id.Auth)
	return MDSClientIdentity{
		Generation: id.Generation, Entity: ceph.EntityName{Type: t.EntityType, ID: t.EntityID}.String(), GlobalID: t.GlobalID, SecretID: t.SecretID,
		TicketExpires: t.Expires, Caps: identityCaps(t), Addresses: presence.ManagerAddresses(id.Addresses),
		PeerGlobalSeq: id.PeerGlobalSeq, Features: id.Features, PeerRestarted: id.PeerRestarted, ConnectionMode: connect.Mode(n.options.ConnectionMode),
	}
}

// MDSClientSession is the server side of one client's lossless session.
// It outlives its transports; its methods are safe for concurrent use.
type MDSClientSession struct {
	messenger *MDSMessenger
	link      *messenger.Link
	// opens serializes the sends that record a reconnect selector.
	opens sync.Mutex
}

// Identity returns the current session's identity; its slices are copies.
func (s *MDSClientSession) Identity() MDSClientIdentity {
	return s.messenger.clientIdentity(s.link.Identity())
}

// State returns a local snapshot.
func (s *MDSClientSession) State() MDSLinkState { return linkState(s.link) }

// Break closes the current transport as a transport fault would; the
// session stays in standby until the client resumes it.
func (s *MDSClientSession) Break() { s.link.Break() }

// Done is closed when the session has closed; Err is then its cause.
func (s *MDSClientSession) Done() <-chan struct{} { return s.link.Done() }

// Err is the session's terminal cause, nil while it is open.
func (s *MDSClientSession) Err() error { return s.link.Err() }

// Close is idempotent and ends the session: queued messages finish as not
// sent and written ones as uncertain, and the client's next reconnect is
// answered with a full SESSION_RESET.
func (s *MDSClientSession) Close() error {
	s.link.Close()
	return nil
}

// MDSClientMessage is one message a client delivered, in arrival order:
// the generation of the session it arrived in and that session's client
// identity, its header, owned copies of its segments and at most one
// decoded field: one of the client-traffic messages, or Command for an
// MCommand (`ceph tell mds.<name>` from a client). Every other type is raw.
// The exported fields report what arrived: Reply and Command.Reply answer
// on the session and generation, with the features and TID, captured at
// receipt.
type MDSClientMessage struct {
	Generation                             uint64
	Identity                               MDSClientIdentity
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Session    *MDSSessionMessage
	Reconnect  *MDSInboundReconnect
	Reclaim    *MDSReclaim
	Request    *MDSInboundRequest
	Caps       *mds.Caps
	CapRelease *MDSCapRelease
	Lease      *mds.Lease
	Metrics    *MDSClientMetrics
	Command    *MDSClientCommand

	reply *mdsClientReply
}

// mdsClientReply is where a received message is answered, fixed at
// receipt.
type mdsClientReply struct {
	session    *MDSClientSession
	generation uint64
	features   uint64
}

// MDSClientCommand is a received MCommand: its TID, FSID field, command
// strings and bulk input (the data segment). Executing it, and the reply's
// content (a stock MDS answers -EACCES unless the caps allow everything,
// MDSDaemon::handle_command), are the consumer's.
type MDSClientCommand struct {
	Transaction uint64
	FSID        ceph.FSID
	Command     []string
	Input       []byte

	reply       *mdsClientReply
	transaction uint64
}

// Next returns the session's oldest undelivered message. Messages accepted
// before the session ended drain first; then Next returns an error
// wrapping ErrMDSPeerExpired and the cause. ctx bounds only this call; a
// canceled call consumes nothing.
func (s *MDSClientSession) Next(ctx context.Context) (*MDSClientMessage, error) {
	m, err := s.link.Next(ctx)
	if err != nil {
		return nil, mdsLinkExpired(ctx, err)
	}
	d := m.Message
	reply := &mdsClientReply{session: s, generation: m.Generation, features: m.Identity.Features}
	out := &MDSClientMessage{
		Generation: m.Generation, Identity: s.messenger.clientIdentity(m.Identity).clone(),
		Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type, Priority: d.Priority,
		Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data,
		reply: reply,
	}
	if v, ok := m.Decoded.(*mdsClientDecoded); ok {
		if c := v.command; c != nil {
			out.Command = &MDSClientCommand{Transaction: d.Transaction, FSID: c.FSID, Command: c.Command, Input: d.Data, reply: reply, transaction: d.Transaction}
		}
		if in := v.inbound; in != nil {
			out.Session, out.Reconnect, out.Reclaim, out.Request = in.Session, in.Reconnect, in.Reclaim, in.Request
			out.Caps, out.CapRelease, out.Lease, out.Metrics = in.Caps, in.CapRelease, in.Lease, in.Metrics
		}
	}
	return out, nil
}

// Send encodes o for the session of generation, with that session's
// features, and queues it. Content the pinned encoder would not write for
// those features (ErrMDSServerContent, ErrMDSServerVersion), a frame over
// MaxFrameSize with its 41-byte header (messenger.ErrLimitExceeded), a stale
// generation (ErrStaleGeneration), a full queue or a closed session refuse
// it before any write, wrapping messenger.ErrNotSent. An MClientSession OPEN records
// its supported_features as the session's reconnect selector (see above).
// ctx bounds only that decision.
func (s *MDSClientSession) Send(ctx context.Context, generation uint64, o MDSClientOutbound) (*MDSSend, error) {
	id := s.link.Identity()
	if id.Generation != generation {
		return nil, daemon.NotSent(presence.ErrStaleGeneration)
	}
	return s.send(ctx, generation, id.Features, o)
}

func (s *MDSClientSession) send(ctx context.Context, generation, features uint64, o MDSClientOutbound) (*MDSSend, error) {
	n := s.messenger
	data, err := mdsproto.EncodeClientOutbound(o, features, n.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	if o.Session == nil || o.Session.Op != mdsproto.SessionOpen {
		return sendLink(ctx, s.link, generation, data)
	}
	s.opens.Lock()
	defer s.opens.Unlock()
	l := s.link
	n.recordMu.Lock()
	previous, had := n.reconnect[l]
	n.reconnect[l] = mdsReconnectRecord{generation: generation, features: slices.Clone(o.Session.SupportedFeatures)}
	n.recordMu.Unlock()
	out, err := sendLink(ctx, l, generation, data)
	if err != nil {
		n.recordMu.Lock()
		if had {
			n.reconnect[l] = previous
		} else {
			delete(n.reconnect, l)
		}
		n.recordMu.Unlock()
	}
	return out, err
}

// Reply sends o to the client that delivered m, for the session generation
// m arrived in and with its features, as Send does: once that generation
// is no longer current it is refused with ErrStaleGeneration. The header
// TID is o's (MClientReply and MClientRequestForward carry the request's
// TID, which is m.Transaction as received).
func (m *MDSClientMessage) Reply(ctx context.Context, o MDSClientOutbound) (*MDSSend, error) {
	h := m.reply
	if h == nil {
		return nil, daemon.NotSent(errors.New("ceph: not a received client message"))
	}
	return h.session.send(ctx, h.generation, h.features, o)
}

// Reply answers the command with MCommandReply and the TID captured at
// receipt: the signed result, the status string and output as the data
// segment, for the session generation the command arrived in. Each call
// sends one reply.
func (c *MDSClientCommand) Reply(ctx context.Context, result int32, status string, output []byte) (*MDSSend, error) {
	h := c.reply
	if h == nil {
		return nil, daemon.NotSent(errors.New("ceph: not a received command"))
	}
	m, err := command.CommandReplyFor(ceph.TellCommandMessage, c.transaction, result, status, output, h.session.messenger.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	return sendLink(ctx, h.session.link, h.generation, m)
}
